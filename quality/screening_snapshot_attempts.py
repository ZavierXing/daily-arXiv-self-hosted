"""Scoped identity-attempt reconciliation for offline snapshot reports."""

from __future__ import annotations

import sqlite3
from typing import Any, Mapping, Sequence


def reconcile_snapshot_attempts(
    conn: sqlite3.Connection,
    *,
    paper_ids: Sequence[str],
    cutoff_ms: int,
    scoped_identity_rows: Sequence[sqlite3.Row],
) -> tuple[dict[tuple[str, int], list[dict[str, Any]]], dict[str, int], dict[str, Any]]:
    """Reconcile as-of-cutoff attempt records and provider-token attribution."""
    cutoff = int(cutoff_ms)
    scoped_paper_ids = {str(paper_id) for paper_id in paper_ids}
    obs_tokens_by_version: dict[tuple[str, int, str, int], int] = {}
    obs_token_versions: dict[tuple[str, int], set[tuple[str, int]]] = {}

    def add_observation(row: Mapping[str, Any] | sqlite3.Row) -> None:
        token = int(row["fetch_token"])
        provider = str(row["provider"])
        version_key = (str(row["arxiv_id"]), int(row["version"]))
        obs_tokens_by_version[
            (version_key[0], version_key[1], provider, token)
        ] = int(row["observation_id"])
        obs_token_versions.setdefault((provider, token), set()).add(version_key)

    for row in scoped_identity_rows:
        add_observation(row)
    if scoped_paper_ids:
        placeholders = ",".join("?" for _ in scoped_paper_ids)
        out_rows = conn.execute(
            f"""SELECT observation_id, arxiv_id, version, provider, fetch_token
                FROM quality_identity_observations
                WHERE observed_at <= ?
                  AND arxiv_id NOT IN ({placeholders})
                ORDER BY observation_id""",
            (cutoff, *sorted(scoped_paper_ids)),
        ).fetchall()
    else:
        out_rows = conn.execute(
            """SELECT observation_id, arxiv_id, version, provider, fetch_token
               FROM quality_identity_observations
               WHERE observed_at <= ?
               ORDER BY observation_id""",
            (cutoff,),
        ).fetchall()
    for row in out_rows:
        add_observation(row)

    candidate_attempts_by_version: dict[tuple[str, int], list[dict[str, Any]]] = {}
    candidate_token_versions: dict[tuple[str, int], set[tuple[str, int]]] = {}
    candidate_attempt_rows_total = 0
    candidate_attempts_total = 0
    candidate_outcome_counts: dict[str, int] = {}
    failed_attempts_without_observation = 0
    pre_request_attempts_without_token = 0
    attempt_rows = conn.execute(
        """SELECT provider, arxiv_id, version, metadata_observation_fingerprint,
                  attempts, last_fetch_token, last_outcome, last_error_class,
                  last_attempt_at, retry_at, terminal, updated_at
           FROM quality_identity_candidate_attempts
           WHERE COALESCE(last_attempt_at, updated_at) <= ?
             AND updated_at <= ?
           ORDER BY arxiv_id, version, updated_at, metadata_observation_fingerprint""",
        (cutoff, cutoff),
    ).fetchall()
    for row in attempt_rows:
        arxiv_id = str(row["arxiv_id"])
        version = int(row["version"])
        provider = str(row["provider"])
        key = (arxiv_id, version)
        token = row["last_fetch_token"]
        if token is not None:
            candidate_token_versions.setdefault((provider, int(token)), set()).add(key)
        if arxiv_id not in scoped_paper_ids:
            continue
        candidate_attempt_rows_total += 1
        mapped_observation_id = (
            obs_tokens_by_version.get((arxiv_id, version, provider, int(token)))
            if token is not None
            else None
        )
        if token is None:
            attribution = "no_provider_token"
            pre_request_attempts_without_token += 1
        elif mapped_observation_id is not None:
            attribution = "mapped_observation"
        else:
            attribution = "unmapped_token"
            failed_attempts_without_observation += 1
        outcome = row["last_outcome"]
        if isinstance(outcome, str):
            candidate_outcome_counts[outcome] = (
                candidate_outcome_counts.get(outcome, 0) + 1
            )
        candidate_attempts_total += int(row["attempts"])
        candidate_attempts_by_version.setdefault(key, []).append(
            {
                "source": "candidate_attempt",
                "provider": provider,
                "metadata_observation_fingerprint": str(
                    row["metadata_observation_fingerprint"]
                ),
                "attempts": int(row["attempts"]),
                "last_fetch_token": token,
                "last_outcome": outcome,
                "last_error_class": row["last_error_class"],
                "last_attempt_at": row["last_attempt_at"],
                "retry_at": row["retry_at"],
                "terminal": bool(row["terminal"]),
                "updated_at": int(row["updated_at"]),
                "mapped_observation_id": mapped_observation_id,
                "attribution": attribution,
            }
        )

    provider_attempts_by_version: dict[tuple[str, int], list[dict[str, Any]]] = {}
    provider_attempt_rows_total = 0
    provider_attempts_scoped = 0
    provider_attempts_out_of_interval = 0
    provider_attempts_attributed = 0
    failed_provider_attempts_without_observation = 0
    unattributed_provider_tokens: list[int] = []
    unattributed_provider_attempts: list[dict[str, Any]] = []
    provider_attempt_rows = conn.execute(
        """SELECT provider, fetch_token, outcome, error_class, received_at,
                  pause_until, retry_at, revision
           FROM quality_identity_provider_attempts
           WHERE received_at <= ?
           ORDER BY received_at, fetch_token""",
        (cutoff,),
    ).fetchall()
    provider_attempt_rows_total = len(provider_attempt_rows)
    for row in provider_attempt_rows:
        provider = str(row["provider"])
        token = int(row["fetch_token"])
        all_versions = obs_token_versions.get(
            (provider, token), set()
        ) | candidate_token_versions.get((provider, token), set())
        if all_versions and all(
            arxiv_id not in scoped_paper_ids for arxiv_id, _ in all_versions
        ):
            provider_attempts_out_of_interval += 1
            continue
        provider_attempts_scoped += 1
        if len(all_versions) != 1:
            reason = (
                "no_matching_attempt_context"
                if not all_versions
                else "ambiguous_provider_token"
            )
            unattributed_provider_tokens.append(token)
            unattributed_provider_attempts.append(
                {
                    "provider": provider,
                    "fetch_token": token,
                    "outcome": str(row["outcome"]),
                    "received_at": int(row["received_at"]),
                    "reason": reason,
                }
            )
            continue
        provider_attempts_attributed += 1
        version_key = next(iter(all_versions))
        mapped_obs = obs_tokens_by_version.get(
            (version_key[0], version_key[1], provider, token)
        )
        if mapped_obs is None:
            failed_provider_attempts_without_observation += 1
        provider_attempts_by_version.setdefault(version_key, []).append(
            {
                "source": "provider_attempt",
                "provider": provider,
                "fetch_token": token,
                "outcome": str(row["outcome"]),
                "error_class": row["error_class"],
                "received_at": int(row["received_at"]),
                "pause_until": row["pause_until"],
                "retry_at": row["retry_at"],
                "revision": int(row["revision"]),
                "mapped_observation_id": mapped_obs,
            }
        )

    attempts_by_version: dict[tuple[str, int], list[dict[str, Any]]] = {}
    for key in set(candidate_attempts_by_version) | set(provider_attempts_by_version):
        attempts_by_version[key] = list(
            candidate_attempts_by_version.get(key, ())
        ) + list(provider_attempts_by_version.get(key, ()))
    evidence_counts = {
        "candidate_attempt_rows_scoped": candidate_attempt_rows_total,
        "candidate_attempts_scoped": candidate_attempts_total,
        "provider_attempts_total_as_of_cutoff": provider_attempt_rows_total,
        "provider_attempts_scoped": provider_attempts_scoped,
        "provider_attempts_out_of_interval": provider_attempts_out_of_interval,
        "provider_attempts_attributed": provider_attempts_attributed,
        "provider_attempts_unattributed": len(unattributed_provider_attempts),
        "failed_attempts_without_observation": failed_attempts_without_observation,
        "failed_provider_attempts_without_observation": (
            failed_provider_attempts_without_observation
        ),
        "pre_request_attempts_without_token": pre_request_attempts_without_token,
    }
    reconciliation = {
        "candidate_attempt_rows": candidate_attempt_rows_total,
        "candidate_attempts_total": candidate_attempts_total,
        "candidate_outcomes": {
            key: candidate_outcome_counts[key] for key in sorted(candidate_outcome_counts)
        },
        "failed_attempts_without_observation": failed_attempts_without_observation,
        "failed_provider_attempts_without_observation": (
            failed_provider_attempts_without_observation
        ),
        "pre_request_attempts_without_token": pre_request_attempts_without_token,
        "provider_attempts_total": provider_attempt_rows_total,
        "provider_attempts_total_as_of_cutoff": provider_attempt_rows_total,
        "provider_attempts_scoped": provider_attempts_scoped,
        "provider_attempts_out_of_interval": provider_attempts_out_of_interval,
        "provider_attempts_attributed": provider_attempts_attributed,
        "provider_attempts_unattributed": len(unattributed_provider_attempts),
        "unattributed_provider_tokens": sorted(unattributed_provider_tokens),
        "unattributed_provider_attempts": unattributed_provider_attempts,
    }
    assert provider_attempts_scoped == (
        provider_attempts_attributed + len(unattributed_provider_attempts)
    )
    assert provider_attempt_rows_total == (
        provider_attempts_scoped + provider_attempts_out_of_interval
    )
    return attempts_by_version, evidence_counts, reconciliation
