"""Deterministic one-snapshot paper evidence evaluation shared by projections."""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from typing import Any, Iterator

from storage.db import read_tx

from quality.eligibility import (
    DEFAULT_FRESHNESS_POLICY,
    ELIGIBILITY_RULE_NAME,
    ELIGIBILITY_RULE_VERSION,
    FreshnessPolicy,
    evaluate_citation,
    evaluate_recorded_publication,
    evaluate_repository,
    freshness_deadline,
    is_fresh,
    repository_history_entry,
)
from quality.models import (
    ARXIV_SOURCE,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.storage import (
    _association_linked_events,
    _association_linked_observations,
    _validate_base_arxiv_id,
    _validate_version,
    get_arxiv_metadata_attempt,
    get_citation_attempt,
    get_repository_attempt,
    list_arxiv_metadata_observations,
    list_citation_observations,
    list_repository_associations,
    list_repository_declarations,
    list_repository_observations,
)


@contextmanager
def _read_snapshot(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """Use one SQLite read snapshot unless the caller already owns a transaction."""
    if conn.in_transaction:
        yield conn
        return
    with read_tx(conn):
        yield conn


def _project_paper_evidence_in_snapshot(
    conn: sqlite3.Connection,
    *,
    arxiv_id: str,
    version: int,
    now_ms: int,
    policy: FreshnessPolicy,
    provider: str,
) -> dict[str, Any]:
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
        "source": "github",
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

    repo_status["rule_version"] = ELIGIBILITY_RULE_VERSION
    repo_status["reason"] = repo_status["unavailable_reason"]
    deadlines = [
        value
        for value in (
            repo_status.get("metadata_freshness_deadline"),
            *(
                entry.get("freshness_deadline")
                for entry in repositories
            ),
        )
        if value is not None
    ]
    repo_status["next_freshness_deadline"] = min(deadlines) if deadlines else None
    repo_status["history"] = declaration_history

    return {
        "schema_version": 1,
        "paper_id": base,
        "version": ver,
        "rule_version": ELIGIBILITY_RULE_VERSION,
        "rule_name": ELIGIBILITY_RULE_NAME,
        "as_of": int(now_ms),
        "evaluated_at_ms": int(now_ms),
        "snapshot": {
            "rule_version": ELIGIBILITY_RULE_VERSION,
            "as_of": int(now_ms),
            "evaluated_at_ms": int(now_ms),
        },
        "recorded_publication": recorded_publication,
        "citation_count": citation_evidence,
        "repositories": repositories,
        "repository_status": repo_status,
    }


def project_paper_evidence_snapshot(
    conn: sqlite3.Connection,
    *,
    arxiv_id: str,
    version: int,
    now_ms: int,
    policy: FreshnessPolicy = DEFAULT_FRESHNESS_POLICY,
    provider: str = SEMANTIC_SCHOLAR_SOURCE,
) -> dict[str, Any]:
    """Evaluate one paper/version from one stored read snapshot and rule version."""
    with _read_snapshot(conn):
        return _project_paper_evidence_in_snapshot(
            conn,
            arxiv_id=arxiv_id,
            version=version,
            now_ms=now_ms,
            policy=policy,
            provider=provider,
        )


evaluate_paper_evidence_snapshot = project_paper_evidence_snapshot
