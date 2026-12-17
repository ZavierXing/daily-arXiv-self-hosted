"""Transactional persistence and read/projection helpers for source-backed evidence."""

from __future__ import annotations

import sqlite3
from dataclasses import replace
from typing import Any

from quality.eligibility import (
    DEFAULT_FRESHNESS_POLICY,
    FreshnessPolicy,
)
from quality.models import (
    ARXIV_SOURCE,
    ArxivMetadataAttempt,
    ArxivMetadataObservation,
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
    parse_provider_arxiv_id,
    sanitize_outcome_reason,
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
    _latest_repository_observation_token,
    _link_reused_evidence_to_association,
    _next_state,
    _resolve_fetch_token,
    _validate_base_arxiv_id,
    _validate_version,
    allocate_fetch_token,
)
from quality.storage_provider import (
    _METADATA_TEXT_LIMITS,
    _PROVIDER_MAX_WAIT_MS,
    _attach_provider_details,
    _citation_recorded_token_outcomes,
    _citation_token_outcomes,
    _consumed_citation_observation_result,
    _consumed_citation_result,
    _current_quality_revision,
    _insert_citation_terminal_outcome_locked,
    _provider_details_from_row,
    _provider_failure_values,
    _provider_token_outcome,
    _record_provider_failure_locked,
    _replay_conflict,
    _safe_retry_after_ms,
    _upsert_provider_success,
    _validate_metadata_text,
    _write_citation_attempt_locked,
    commit_citation_outcome,
    get_provider_state,
    persist_prepared_arxiv_metadata_observation,
    provider_wait_until,
    record_arxiv_metadata_attempt,
    record_arxiv_metadata_observation,
    record_citation_attempt,
    record_citation_observation,
    record_citation_provider_attempt,
    record_provider_failure,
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
    policy: FreshnessPolicy | None = None,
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
        effective_policy, _ = resolve_effective_policy(conn, policy, persist=False)
        remember_effective_policy(conn, effective_policy)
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
        record_evidence_dirty(
            conn,
            source="repository",
            repo_key=identity.key,
            now_ms=now_ms,
        )
        upsert_freshness_event(
            conn,
            source="repository",
            repo_key=identity.key,
            revision=revision,
            due_at_ms=int(now_ms) + effective_policy.repository_freshness_ms,
        )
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
    policy: FreshnessPolicy | None = None,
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
        effective_policy, _ = resolve_effective_policy(conn, policy, persist=False)
        remember_effective_policy(conn, effective_policy)
        revision, publication_token = _next_state(
            conn, now_ms, advance_publication=True
        )
        if next_retry_at is None and outcome in TRANSIENT_PROVIDER_OUTCOMES:
            next_retry_at = now_ms + effective_policy.transient_retry_ms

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
        record_evidence_dirty(
            conn,
            source="repository",
            repo_key=identity.key,
            now_ms=now_ms,
        )
        if definitive_update:
            remove_freshness_event(
                conn,
                source="repository",
                repo_key=identity.key,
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

def record_repository_provider_attempt(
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
    retry_after_ms: int | None = None,
    policy: FreshnessPolicy | None = None,
) -> CommitResult:
    identity = _validate_repository_identity(repo_key)
    if outcome not in TRANSIENT_PROVIDER_OUTCOMES:
        raise ValueError(
            f"Unsupported repository provider attempt outcome: {outcome!r}"
        )
    error_class = sanitize_outcome_reason(outcome, error_class)
    with _atomic(conn):
        effective_policy, _ = resolve_effective_policy(
            conn, policy, persist=False
        )
        declaration_error = _check_repository_declaration(
            conn, identity.key, declaration_id, association_id
        )
        if declaration_error is not None:
            return declaration_error
        token = _resolve_fetch_token(conn, fetch_token, now_ms)
        conflict = _replay_conflict(
            conn,
            existing_outcomes=_repository_recorded_token_outcomes(
                conn, identity.key, token
            ),
            expected_outcome=outcome,
            fetch_token=token,
        )
        if conflict is not None:
            return _attach_provider_details(conn, conflict, GITHUB_SOURCE)
        provider_result = _record_provider_failure_locked(
            conn,
            provider=GITHUB_SOURCE,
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
                provider_wait_until(conn, GITHUB_SOURCE, now_ms=now_ms)
                or (now_ms + effective_policy.transient_retry_ms)
            )
        )
        result = record_repository_attempt(
            conn,
            repo_key=identity.key,
            outcome=outcome,
            now_ms=now_ms,
            fetch_token=token,
            declaration_id=declaration_id,
            association_id=association_id,
            error_class=error_class,
            next_retry_at=effective_next_retry,
            policy=effective_policy,
        )
        return _attach_provider_details(conn, result, GITHUB_SOURCE)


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
    policy: FreshnessPolicy | None = None,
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
        effective_policy, _ = resolve_effective_policy(
            conn, policy, persist=False
        )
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
                    policy=effective_policy,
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
                    policy=effective_policy,
                )
                if not requested_matches or provider_result.stale:
                    return _attach_provider_details(
                        conn, provider_result, GITHUB_SOURCE
                    )
                effective_retry_at = provider_wait_until(
                    conn, GITHUB_SOURCE, now_ms=now_ms
                ) or (now_ms + effective_policy.transient_retry_ms)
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
                    policy=effective_policy,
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
                policy=effective_policy,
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
                    policy=effective_policy,
                )
                if provider_result.stale:
                    return _attach_provider_details(
                        conn, provider_result, GITHUB_SOURCE
                    )
                effective_retry_at = provider_wait_until(
                    conn, GITHUB_SOURCE, now_ms=now_ms
                ) or (now_ms + effective_policy.transient_retry_ms)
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
                    policy=effective_policy,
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
                policy=effective_policy,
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
    policy: FreshnessPolicy | None = None,
    provider: str = SEMANTIC_SCHOLAR_SOURCE,
) -> dict[str, Any]:
    """Build one deterministic locale-neutral evidence snapshot for a paper version."""
    from quality.snapshot import project_paper_evidence_snapshot

    if policy is None:
        policy = resolve_effective_policy(conn, None, persist=False)[0]
    return project_paper_evidence_snapshot(
        conn,
        arxiv_id=arxiv_id,
        version=version,
        now_ms=now_ms,
        policy=policy,
        provider=provider,
    )

def project_paper_evidence_snapshot(
    conn: sqlite3.Connection,
    *,
    arxiv_id: str,
    version: int,
    now_ms: int,
    policy: FreshnessPolicy | None = None,
    provider: str = SEMANTIC_SCHOLAR_SOURCE,
) -> dict[str, Any]:
    """Deterministic one-snapshot evidence API shared by callers and projections."""
    from quality.snapshot import project_paper_evidence_snapshot as _project

    if policy is None:
        policy = resolve_effective_policy(conn, None, persist=False)[0]
    return _project(
        conn,
        arxiv_id=arxiv_id,
        version=version,
        now_ms=now_ms,
        policy=policy,
        provider=provider,
    )


evaluate_paper_evidence_snapshot = project_paper_evidence_snapshot


def project_date_evidence(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """Compatibility wrapper exposing the locale-neutral date projection."""
    from quality.projection import project_date_evidence as _project

    return _project(*args, **kwargs)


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
