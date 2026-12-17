"""Resumable per-source quality worker execution over frozen target state."""

from __future__ import annotations

import os
import sqlite3
import time
import uuid
from dataclasses import replace
from typing import Any, Callable, Mapping

from quality.arxiv_metadata import (
    ArxivMetadataPreparationError,
    PreparedArxivObservation,
    prepare_arxiv_metadata_observation,
)
from quality.eligibility import DEFAULT_FRESHNESS_POLICY, FreshnessPolicy
from quality.models import (
    ARXIV_ATTEMPT_OUTCOMES,
    ARXIV_SOURCE,
    CITATION_ACCEPTED,
    CITATION_ATTEMPT_OUTCOMES,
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
    REPOSITORY_INACCESSIBLE,
    SEMANTIC_SCHOLAR_SOURCE,
    SQLITE_MAX_INT,
    TRANSIENT_PROVIDER_OUTCOMES,
)
from quality.outcomes import canonical_repository_from_identity, parse_provider_arxiv_id
from quality.storage import (
    allocate_fetch_token,
    find_open_repository_declarations,
    persist_prepared_arxiv_metadata_observation,
    provider_wait_until,
    record_arxiv_metadata_attempt,
    record_citation_attempt,
    record_citation_observation,
    record_provider_failure,
    record_repository_attempt,
    record_repository_observation,
)
from quality.targets import TARGET_JOB_CITATION, TARGET_JOB_VERSION
from quality.worker_state import (
    DEFAULT_BUDGET_RETRY_MS,
    DEFAULT_LEASE_MS,
    DEFAULT_PROVIDER_BUDGETS,
    DEFAULT_RETRY_DELAY_MS,
    MAX_PROVIDER_BUDGET,
    MAX_WORK_ITEMS,
    MAX_WORKER_DELAY_MS,
    PROVIDER_FAILURE_OUTCOMES,
    RETRY_WORK_OUTCOMES,
    SOURCE_ARXIV,
    SOURCE_CITATION,
    SOURCE_ORDER,
    SOURCE_PROVIDER,
    SOURCE_REPOSITORY,
    TERMINAL_WORK_OUTCOMES,
    WORK_OUTCOMES,
    WORK_OUTCOME_ACCEPTED,
    WORK_OUTCOME_BUDGET_STOPPED,
    WORK_OUTCOME_DECLARATION_MISSING,
    WORK_OUTCOME_FAILED,
    WORK_OUTCOME_FRESH,
    WORK_OUTCOME_NO_RECORD,
    WORK_OUTCOME_PROVIDER_PAUSED,
    WORK_OUTCOME_RETRYABLE,
    WORK_OUTCOME_SUBJECT_MISSING,
    WORK_OUTCOME_TERMINAL,
    WORK_SOURCES,
    WORK_STATUS_LEASED,
    WORK_STATUS_PENDING,
    WORK_STATUS_RETRY_WAIT,
    WORK_STATUS_TERMINAL,
    WORK_STATUSES,
    WORKER_FORMAT_VERSION,
    WORKER_NAMESPACE,
    WorkerBudgetState,
    WorkerContext,
    WorkerError,
    WorkerFetchResult,
    WorkerRunResult,
    WorkerRunState,
    WorkerSendGrant,
    WorkerSettlement,
    WorkerSourceHandler,
    WorkerStateError,
    WorkerWorkItem,
    _ERROR_CLASS_RE,
    _SettlementCommitFailed,
    _load_run_state,
    _normalize_budgets,
    _parse_work,
    _resolve_clock,
    _validate_delay_ms,
    _validate_int,
    _validate_owner_id,
    _validate_run_id,
    _work_id_for,
    _work_items_from_target_set,
    _work_to_dict,
    _write_budget_for_run,
    _write_meta,
    _write_work,
    create_successor_worker_run,
    initialize_worker_run,
    initialize_worker_run_from_target_set,
    inspect_worker_run,
)
from quality.worker_settlement import (
    _normalize_result,
    _persist_settlements,
    _prepare_settlement_observations,
    _settlement_is_definitive_repository,
    _settlement_is_success,
    _validate_settlements,
)
from storage.config import get_store_dir
from storage.db import read_tx, write_tx


def _effective_policy_snapshot(
    conn: sqlite3.Connection, fallback: FreshnessPolicy
) -> FreshnessPolicy:
    from quality.publication_state import resolve_effective_policy

    policy, _changed = resolve_effective_policy(conn, fallback, persist=False)
    return policy


def _subject_error(conn: sqlite3.Connection, item: WorkerWorkItem) -> str | None:
    if item.source == SOURCE_CITATION:
        row = conn.execute(
            "SELECT 1 FROM papers WHERE arxiv_id=?", (item.arxiv_id,)
        ).fetchone()
        return None if row is not None else WORK_OUTCOME_SUBJECT_MISSING
    if item.target_version is None or item.target_version < 1:
        return WORK_OUTCOME_SUBJECT_MISSING
    row = conn.execute(
        """SELECT 1 FROM paper_versions pv
           JOIN papers p ON p.arxiv_id = pv.arxiv_id
           WHERE pv.arxiv_id=? AND pv.version=?""",
        (item.arxiv_id, item.target_version),
    ).fetchone()
    return None if row is not None else WORK_OUTCOME_SUBJECT_MISSING


def _open_repository_bindings(
    conn: sqlite3.Connection, arxiv_id: str, version: int
) -> tuple[tuple[int, str], ...]:
    rows = conn.execute(
        """SELECT association_id, repo_key
           FROM quality_repository_associations
           WHERE arxiv_id=? AND version=?
             AND ended_at IS NULL
             AND declaration_provenance='verified_exact'
           ORDER BY association_id ASC""",
        (arxiv_id, int(version)),
    ).fetchall()
    bindings: list[tuple[int, str]] = []
    for row in rows:
        association_id = int(row["association_id"])
        repo_key = str(row["repo_key"])
        open_decls = find_open_repository_declarations(conn, repo_key)
        if any(
            assoc_id == association_id
            for _identity, _decl_id, assoc_id in open_decls
        ):
            bindings.append((association_id, repo_key))
    return tuple(bindings)


def _safe_error_code(outcome: Any, default: str = "retry_wait") -> str:
    text = str(outcome or "")
    return text if _ERROR_CLASS_RE.fullmatch(text) is not None else default


def _source_readiness(
    conn: sqlite3.Connection,
    item: WorkerWorkItem,
    *,
    now_ms: int,
    policy: FreshnessPolicy,
    open_bindings: tuple[tuple[int, str], ...] | None = None,
    completed_bindings: tuple[tuple[int, str], ...] = (),
) -> tuple[str, int | None, str | None] | None:
    if item.source == SOURCE_CITATION:
        row = conn.execute(
            """SELECT observed_at
               FROM quality_citation_observations
               WHERE arxiv_id=? AND provider=?
               ORDER BY fetch_token DESC, observation_id DESC
               LIMIT 1""",
            (item.arxiv_id, item.provider),
        ).fetchone()
        if row is not None and now_ms < int(row["observed_at"]) + policy.citation_freshness_ms:
            return ("fresh", None, None)
        attempt = conn.execute(
            """SELECT last_outcome, next_retry_at, no_record_until
               FROM quality_citation_attempts
               WHERE arxiv_id=? AND provider=?""",
            (item.arxiv_id, item.provider),
        ).fetchone()
        if attempt is not None:
            outcome = str(attempt["last_outcome"])
            if outcome == "not_indexed":
                until = attempt["no_record_until"]
                if until is None:
                    until = attempt["next_retry_at"]
                if until is not None and now_ms < int(until):
                    return ("retry", int(until), "not_indexed")
            next_retry = attempt["next_retry_at"]
            if next_retry is not None and now_ms < int(next_retry):
                return ("retry", int(next_retry), _safe_error_code(outcome))
        return None

    if item.source == SOURCE_ARXIV:
        row = conn.execute(
            """SELECT observed_at, identity_provenance
               FROM quality_arxiv_metadata_observations
               WHERE arxiv_id=? AND version=?
               ORDER BY fetch_token DESC, observation_id DESC
               LIMIT 1""",
            (item.arxiv_id, item.target_version),
        ).fetchone()
        if (
            row is not None
            and row["identity_provenance"] == "verified_exact"
            and now_ms
            < int(row["observed_at"]) + policy.arxiv_metadata_freshness_ms
        ):
            return ("fresh", None, None)
        attempt = conn.execute(
            """SELECT last_outcome, next_retry_at
               FROM quality_arxiv_metadata_attempts
               WHERE arxiv_id=? AND version=?""",
            (item.arxiv_id, item.target_version),
        ).fetchone()
        if attempt is not None:
            next_retry = attempt["next_retry_at"]
            if next_retry is not None and now_ms < int(next_retry):
                return (
                    "retry",
                    int(next_retry),
                    _safe_error_code(attempt["last_outcome"]),
                )
        return None

    # Repository work readiness is evaluated over unfinished repository bindings.
    bindings = open_bindings or ()
    completed = set(completed_bindings)
    todo = [binding for binding in bindings if binding not in completed]
    if not todo:
        return None
    states = _repository_binding_states(
        conn,
        item,
        todo,
        now_ms=now_ms,
        policy=policy,
    )
    ready = [binding for binding in todo if states[binding][0] == "ready"]
    if ready:
        return None
    waiting = [
        int(states[binding][1])
        for binding in todo
        if states[binding][0] == "wait"
        and states[binding][1] is not None
    ]
    if waiting:
        return ("retry", min(waiting), "retry_wait")
    if all(states[binding][0] == "fresh" for binding in todo):
        return ("fresh", None, None)
    return None


def _repository_binding_states(
    conn: sqlite3.Connection,
    item: WorkerWorkItem,
    bindings: tuple[tuple[int, str], ...],
    *,
    now_ms: int,
    policy: FreshnessPolicy,
) -> dict[tuple[int, str], tuple[str, int | None]]:
    meta = conn.execute(
        """SELECT observed_at, identity_provenance
           FROM quality_arxiv_metadata_observations
           WHERE arxiv_id=? AND version=?
           ORDER BY fetch_token DESC, observation_id DESC
           LIMIT 1""",
        (item.arxiv_id, item.target_version),
    ).fetchone()
    metadata_fresh = bool(
        meta is not None
        and meta["identity_provenance"] == "verified_exact"
        and now_ms
        < int(meta["observed_at"]) + policy.arxiv_metadata_freshness_ms
    )
    states: dict[tuple[int, str], tuple[str, int | None]] = {}
    for binding in bindings:
        _assoc_id, repo_key = binding
        obs = conn.execute(
            """SELECT observed_at, fetch_token, fact_provenance
               FROM quality_repository_observations
               WHERE repo_key=?
               ORDER BY fetch_token DESC, observation_id DESC
               LIMIT 1""",
            (repo_key,),
        ).fetchone()
        attempt = conn.execute(
            """SELECT last_outcome, next_retry_at, definitive_outcome,
                      definitive_fetch_token, last_fetch_token
               FROM quality_repository_attempts
               WHERE repo_key=?""",
            (repo_key,),
        ).fetchone()
        blocked_definitive = False
        if attempt is not None:
            obs_token = int(obs["fetch_token"]) if obs is not None else 0
            definitive_token = attempt["definitive_fetch_token"]
            if (
                attempt["definitive_outcome"] == REPOSITORY_INACCESSIBLE
                and definitive_token is not None
                and int(definitive_token) > obs_token
            ):
                blocked_definitive = True
            elif (
                attempt["last_outcome"] == REPOSITORY_INACCESSIBLE
                and int(attempt["last_fetch_token"]) > obs_token
            ):
                blocked_definitive = True
        fresh = bool(
            metadata_fresh
            and obs is not None
            and obs["fact_provenance"] == "verified_exact"
            and not blocked_definitive
            and now_ms
            < int(obs["observed_at"]) + policy.repository_freshness_ms
        )
        if fresh:
            states[binding] = ("fresh", None)
            continue
        if attempt is not None and attempt["next_retry_at"] is not None:
            retry_at = int(attempt["next_retry_at"])
            if retry_at > now_ms:
                states[binding] = ("wait", retry_at)
                continue
        states[binding] = ("ready", None)
    return states

def _refund_undispatched_grants(
    conn: sqlite3.Connection,
    run_id: str,
    item: WorkerWorkItem,
    budgets: dict[str, Any],
    now_ms: int,
) -> tuple[WorkerWorkItem, bool]:
    undispatched = [
        grant for grant in item.send_grants if grant.started_at_ms is None
    ]
    if not undispatched:
        return item, False
    removed_tokens = {grant.token for grant in undispatched}
    budget = budgets[item.provider]
    updated_budget = replace(
        budget,
        used=max(0, int(budget.used) - len(undispatched)),
        updated_at_ms=now_ms,
    )
    budgets[item.provider] = updated_budget
    _write_budget_for_run(conn, run_id, updated_budget)
    updated_item = replace(
        item,
        send_tokens=tuple(
            token for token in item.send_tokens if token not in removed_tokens
        ),
        send_grants=tuple(
            grant for grant in item.send_grants if grant.token not in removed_tokens
        ),
        updated_at_ms=now_ms,
    )
    return updated_item, True


def _claim_next_work(
    conn: sqlite3.Connection,
    *,
    run_id: str,
    owner_id: str,
    now_ms: int,
    clock: Callable[[], int],
    store_dir: str,
    policy: FreshnessPolicy,
) -> WorkerContext | None:
    with write_tx(conn):
        state = _load_run_state(conn, run_id)
        if state.retired or state.successor_run_id is not None:
            return None
        policy = _effective_policy_snapshot(conn, policy)
        items = list(state.items)
        budgets = dict(state.budgets)
        by_id = {item.work_id: item for item in items}
        modified: list[WorkerWorkItem] = []
        claimed: WorkerContext | None = None
        for idx, item in enumerate(items):
            if item.status == WORK_STATUS_TERMINAL:
                continue
            if item.status == WORK_STATUS_LEASED:
                if (
                    item.lease_expires_at_ms is not None
                    and item.lease_expires_at_ms > now_ms
                ):
                    continue
            elif item.status == WORK_STATUS_RETRY_WAIT:
                if item.next_retry_at is not None and item.next_retry_at > now_ms:
                    continue
            elif item.status != WORK_STATUS_PENDING:
                raise WorkerStateError("invalid worker status")

            item, refunded = _refund_undispatched_grants(
                conn, run_id, item, budgets, now_ms
            )
            if refunded:
                items[idx] = item
                by_id[item.work_id] = item
                modified.append(item)

            subject_error = _subject_error(conn, item)
            if subject_error is not None:
                updated = replace(
                    item,
                    status=WORK_STATUS_TERMINAL,
                    last_outcome=subject_error,
                    lease_owner=None,
                    lease_token=None,
                    lease_expires_at_ms=None,
                    next_retry_at=None,
                    completed_at_ms=now_ms,
                    error_class=None,
                    updated_at_ms=now_ms,
                )
                items[idx] = updated
                by_id[updated.work_id] = updated
                modified.append(updated)
                continue

            bindings = item.bindings
            completed_bindings = item.completed_bindings
            open_bindings: tuple[tuple[int, str], ...] | None = None
            if item.source == SOURCE_REPOSITORY:
                open_bindings = _open_repository_bindings(
                    conn, item.arxiv_id, int(item.target_version or 0)
                )
                open_set = set(open_bindings)
                completed_bindings = tuple(
                    binding
                    for binding in item.completed_bindings
                    if binding in open_set
                )
                dep = by_id.get(item.depends_on or "")
                if dep is None:
                    raise WorkerStateError("worker dependency missing")
                if dep.status != WORK_STATUS_TERMINAL and not open_bindings:
                    continue
                if not open_bindings:
                    updated = replace(
                        item,
                        status=WORK_STATUS_TERMINAL,
                        last_outcome=WORK_OUTCOME_DECLARATION_MISSING,
                        lease_owner=None,
                        lease_token=None,
                        lease_expires_at_ms=None,
                        next_retry_at=None,
                        bindings=(),
                        completed_bindings=(),
                        send_tokens=(),
                        send_grants=(),
                        completed_at_ms=now_ms,
                        error_class=None,
                        updated_at_ms=now_ms,
                    )
                    items[idx] = updated
                    by_id[updated.work_id] = updated
                    modified.append(updated)
                    continue
                bindings = open_bindings
                todo_bindings = [
                    binding
                    for binding in open_bindings
                    if binding not in set(completed_bindings)
                ]
                if not todo_bindings:
                    updated = replace(
                        item,
                        status=WORK_STATUS_TERMINAL,
                        last_outcome=WORK_OUTCOME_FRESH,
                        lease_owner=None,
                        lease_token=None,
                        lease_expires_at_ms=None,
                        next_retry_at=None,
                        bindings=bindings,
                        completed_bindings=completed_bindings,
                        completed_at_ms=now_ms,
                        error_class=None,
                        updated_at_ms=now_ms,
                    )
                    items[idx] = updated
                    by_id[updated.work_id] = updated
                    modified.append(updated)
                    continue
                binding_states = _repository_binding_states(
                    conn,
                    item,
                    tuple(todo_bindings),
                    now_ms=now_ms,
                    policy=policy,
                )
                ready_bindings = [
                    binding
                    for binding in todo_bindings
                    if binding_states[binding][0] == "ready"
                ]
                waiting_retries = [
                    int(binding_states[binding][1])
                    for binding in todo_bindings
                    if binding_states[binding][0] == "wait"
                    and binding_states[binding][1] is not None
                ]
                if not ready_bindings:
                    if waiting_retries:
                        updated = replace(
                            item,
                            status=WORK_STATUS_RETRY_WAIT,
                            last_outcome=WORK_OUTCOME_RETRYABLE,
                            lease_owner=None,
                            lease_token=None,
                            lease_expires_at_ms=None,
                            next_retry_at=min(waiting_retries),
                            bindings=bindings,
                            completed_bindings=completed_bindings,
                            completed_at_ms=None,
                            error_class="retry_wait",
                            updated_at_ms=now_ms,
                        )
                    else:
                        updated = replace(
                            item,
                            status=WORK_STATUS_TERMINAL,
                            last_outcome=WORK_OUTCOME_FRESH,
                            lease_owner=None,
                            lease_token=None,
                            lease_expires_at_ms=None,
                            next_retry_at=None,
                            bindings=bindings,
                            completed_bindings=completed_bindings,
                            completed_at_ms=now_ms,
                            error_class=None,
                            updated_at_ms=now_ms,
                        )
                    items[idx] = updated
                    by_id[updated.work_id] = updated
                    modified.append(updated)
                    continue
                ready_set = set(ready_bindings)
                bindings = tuple(ready_bindings) + tuple(
                    binding
                    for binding in open_bindings
                    if binding not in ready_set
                )

            readiness = _source_readiness(
                conn,
                item,
                now_ms=now_ms,
                policy=policy,
                open_bindings=open_bindings,
                completed_bindings=completed_bindings,
            )
            if readiness is not None:
                kind, retry_until, reason = readiness
                if kind == "fresh":
                    updated = replace(
                        item,
                        status=WORK_STATUS_TERMINAL,
                        last_outcome=WORK_OUTCOME_FRESH,
                        lease_owner=None,
                        lease_token=None,
                        lease_expires_at_ms=None,
                        next_retry_at=None,
                        bindings=bindings,
                        completed_bindings=completed_bindings,
                        completed_at_ms=now_ms,
                        error_class=None,
                        updated_at_ms=now_ms,
                    )
                else:
                    updated = replace(
                        item,
                        status=WORK_STATUS_RETRY_WAIT,
                        last_outcome=WORK_OUTCOME_RETRYABLE,
                        lease_owner=None,
                        lease_token=None,
                        lease_expires_at_ms=None,
                        next_retry_at=retry_until,
                        bindings=bindings,
                        completed_bindings=completed_bindings,
                        completed_at_ms=None,
                        error_class=reason,
                        updated_at_ms=now_ms,
                    )
                items[idx] = updated
                by_id[updated.work_id] = updated
                modified.append(updated)
                continue

            wait_until = provider_wait_until(conn, item.provider, now_ms)
            if wait_until is not None:
                updated = replace(
                    item,
                    status=WORK_STATUS_RETRY_WAIT,
                    last_outcome=WORK_OUTCOME_PROVIDER_PAUSED,
                    next_retry_at=wait_until,
                    lease_owner=None,
                    lease_token=None,
                    lease_expires_at_ms=None,
                    bindings=bindings,
                    completed_bindings=completed_bindings,
                    completed_at_ms=None,
                    error_class=None,
                    updated_at_ms=now_ms,
                )
                items[idx] = updated
                by_id[updated.work_id] = updated
                modified.append(updated)
                continue

            budget = budgets[item.provider]
            if budget.used >= budget.limit:
                updated = replace(
                    item,
                    status=WORK_STATUS_RETRY_WAIT,
                    last_outcome=WORK_OUTCOME_BUDGET_STOPPED,
                    next_retry_at=now_ms + state.budget_retry_ms,
                    lease_owner=None,
                    lease_token=None,
                    lease_expires_at_ms=None,
                    bindings=bindings,
                    completed_bindings=completed_bindings,
                    completed_at_ms=None,
                    error_class=None,
                    updated_at_ms=now_ms,
                )
                items[idx] = updated
                by_id[updated.work_id] = updated
                modified.append(updated)
                continue

            token = state.next_lease_token + 1
            updated = replace(
                item,
                status=WORK_STATUS_LEASED,
                last_outcome=None,
                attempt_count=item.attempt_count + 1,
                lease_owner=owner_id,
                lease_token=token,
                lease_expires_at_ms=now_ms + state.lease_ms,
                next_retry_at=None,
                bindings=bindings,
                completed_bindings=completed_bindings,
                send_tokens=(),
                send_grants=(),
                last_attempt_at_ms=now_ms,
                completed_at_ms=None,
                error_class=None,
                updated_at_ms=now_ms,
            )
            items[idx] = updated
            by_id[updated.work_id] = updated
            modified.append(updated)
            for changed in modified:
                _write_work(conn, changed)
            new_state = replace(
                state,
                items=tuple(items),
                budgets=budgets,
                next_lease_token=token,
                updated_at_ms=now_ms,
            )
            _write_meta(conn, new_state)
            claimed = WorkerContext(
                run_id=run_id,
                owner_id=owner_id,
                lease_token=token,
                now_ms=now_ms,
                store_dir=store_dir,
                item=updated,
                _conn=conn,
                _clock=clock,
                _policy=policy,
                _lease_deadline_mono=time.monotonic()
                + max(0, int(updated.lease_expires_at_ms) - int(now_ms)) / 1000.0,
            )
            break
        if claimed is None:
            for changed in modified:
                _write_work(conn, changed)
            if modified:
                new_state = replace(
                    state,
                    items=tuple(items),
                    budgets=budgets,
                    updated_at_ms=now_ms,
                )
                _write_meta(conn, new_state)
            return None
        return claimed


def _revocation_deadline() -> float:
    return time.monotonic() + 0.1


def _consume_worker_send(
    conn: sqlite3.Connection,
    *,
    run_id: str,
    work_id: str,
    owner_id: str,
    lease_token: int,
    provider: str,
    clock: Callable[[], int],
    lease_expires_at_ms: int | None,
    policy: FreshnessPolicy,
    requested_binding: tuple[int, str] | None,
    deadline_mono: float,
) -> WorkerSendGrant | None:
    if provider not in KNOWN_PROVIDERS:
        raise WorkerError(f"unknown provider: {provider!r}")
    if lease_expires_at_ms is None or deadline_mono <= time.monotonic():
        return None
    grant_box: list[WorkerSendGrant | None] = [None]
    try:
        with write_tx(conn, deadline_mono=deadline_mono):
            now_ms = clock()
            state = _load_run_state(conn, run_id)
            if state.retired or state.successor_run_id is not None:
                return None
            policy = _effective_policy_snapshot(conn, policy)
            item = next(
                (entry for entry in state.items if entry.work_id == work_id), None
            )
            if (
                item is None
                or item.status != WORK_STATUS_LEASED
                or item.lease_token != lease_token
                or item.lease_owner != owner_id
                or item.lease_expires_at_ms is None
                or now_ms >= item.lease_expires_at_ms
            ):
                return None
            if provider != item.provider:
                raise WorkerError("worker budget provider mismatch")
            if _subject_error(conn, item) is not None:
                return None
            association_id: int | None = None
            repo_key: str | None = None
            grant_version = (
                None if item.source == SOURCE_CITATION else item.target_version
            )
            if item.source == SOURCE_REPOSITORY:
                current = _open_repository_bindings(
                    conn, item.arxiv_id, int(item.target_version or 0)
                )
                current_set = set(current)
                completed_set = set(item.completed_bindings)
                todo = [
                    binding
                    for binding in item.bindings
                    if binding in current_set
                    and binding not in completed_set
                ]
                if not todo:
                    return None
                states = _repository_binding_states(
                    conn,
                    item,
                    tuple(todo),
                    now_ms=now_ms,
                    policy=policy,
                )
                ready = [
                    binding for binding in todo if states[binding][0] == "ready"
                ]
                if not ready:
                    return None
                if requested_binding is not None:
                    if requested_binding not in ready:
                        return None
                    chosen = requested_binding
                else:
                    already_granted = {
                        (grant.association_id, grant.repo_key)
                        for grant in item.send_grants
                        if grant.lease_token == lease_token
                        and grant.token in item.send_tokens
                    }
                    unbound = [
                        binding
                        for binding in ready
                        if binding not in already_granted
                    ]
                    if not unbound:
                        return None
                    chosen = unbound[0]
                association_id, repo_key = chosen
            elif requested_binding is not None:
                return None
            if provider_wait_until(conn, provider, now_ms) is not None:
                return None
            budget = state.budgets[provider]
            if budget.used >= budget.limit:
                return None
            fetch_token = allocate_fetch_token(conn, now_ms)
            grant = WorkerSendGrant(
                token=int(fetch_token),
                lease_token=int(lease_token),
                provider=item.provider,
                arxiv_id=item.arxiv_id,
                version=grant_version,
                association_id=association_id,
                repo_key=repo_key,
                admitted_at_ms=int(now_ms),
                lease_expires_at_ms=int(item.lease_expires_at_ms),
                dispatched_at_ms=None,
                started_at_ms=None,
            )
            updated_item = replace(
                item,
                send_tokens=item.send_tokens + (int(fetch_token),),
                send_grants=item.send_grants + (grant,),
                updated_at_ms=now_ms,
            )
            updated_budget = replace(
                budget,
                used=budget.used + 1,
                updated_at_ms=now_ms,
            )
            _write_budget_for_run(conn, run_id, updated_budget)
            _write_work(conn, updated_item)
            new_items = tuple(
                updated_item if entry.work_id == work_id else entry
                for entry in state.items
            )
            _write_meta(
                conn,
                replace(
                    state,
                    items=new_items,
                    budgets={**state.budgets, provider: updated_budget},
                    updated_at_ms=now_ms,
                ),
            )
            grant_box[0] = grant
    except sqlite3.OperationalError:
        return None
    grant = grant_box[0]
    if grant is None:
        return None
    post_ms = int(clock())
    if (
        post_ms >= grant.lease_expires_at_ms
        or time.monotonic() >= deadline_mono
        or not _dispatch_grant_allowed(
            conn,
            run_id=run_id,
            work_id=work_id,
            owner_id=owner_id,
            lease_token=lease_token,
            provider=provider,
            grant=grant,
            now_ms=post_ms,
            policy=policy,
        )
    ):
        _revoke_worker_send(
            conn,
            run_id=run_id,
            work_id=work_id,
            owner_id=owner_id,
            lease_token=lease_token,
            token=grant.token,
            now_ms=post_ms,
            deadline_mono=_revocation_deadline(),
        )
        return None
    return grant


def _admit_worker_send(
    ctx: Any,
    provider: str | None = None,
    *,
    binding: tuple[int, str] | list[Any] | None = None,
    association_id: int | None = None,
    repo_key: str | None = None,
    operation_deadline_mono: float | None = None,
) -> dict[str, Any]:
    """Admit one actual provider send and return a typed result dictionary."""
    from quality.worker_init import _validate_binding_pair

    chosen = ctx.item.provider if provider is None else provider
    requested_binding = _validate_binding_pair(
        binding=binding,
        association_id=association_id,
        repo_key=repo_key,
    )
    deadline = ctx._operation_deadline_mono(operation_deadline_mono)
    if time.monotonic() >= deadline:
        return {
            "allowed": False,
            "reason": "deadline",
            "wait_until_ms": None,
            "token": None,
            "admitted_at_ms": None,
            "deadline_mono": None,
        }
    allowed = ctx.consume_send(
        chosen,
        binding=binding,
        association_id=association_id,
        repo_key=repo_key,
        operation_deadline_mono=operation_deadline_mono,
    )
    if allowed:
        grant = ctx.current_grant
        if grant is not None:
            return {
                "allowed": True,
                "reason": None,
                "wait_until_ms": None,
                "token": int(grant.token),
                "admitted_at_ms": int(grant.admitted_at_ms),
                "deadline_mono": deadline,
            }
        allowed = False
    reason, wait_until = _worker_send_refusal_reason(
        ctx,
        chosen,
        requested_binding,
        deadline_mono=deadline,
    )
    return {
        "allowed": False,
        "reason": reason,
        "wait_until_ms": wait_until,
        "token": None,
        "admitted_at_ms": None,
        "deadline_mono": deadline,
    }


def _worker_send_refusal_reason(
    ctx: Any,
    provider: str,
    requested_binding: tuple[int, str] | None,
    *,
    deadline_mono: float,
) -> tuple[str, int | None]:
    conn = ctx._conn
    now_ms = int(ctx._clock())
    if time.monotonic() >= deadline_mono:
        return "deadline", None
    try:
        state = _load_run_state(conn, ctx.run_id)
    except Exception:
        return "lease_lost", None
    if state.retired or state.successor_run_id is not None:
        return "run_inactive", None
    item = next((e for e in state.items if e.work_id == ctx.item.work_id), None)
    if (
        item is None
        or item.status != WORK_STATUS_LEASED
        or item.lease_token != ctx.lease_token
        or item.lease_owner != ctx.owner_id
        or item.lease_expires_at_ms is None
    ):
        return "lease_lost", None
    if now_ms >= int(item.lease_expires_at_ms):
        return "deadline", None
    if provider != item.provider or provider not in KNOWN_PROVIDERS:
        return "provider_mismatch", None
    policy = _effective_policy_snapshot(conn, ctx._policy)
    subject_error = _subject_error(conn, item)
    if subject_error is not None:
        return str(subject_error), None
    if item.source == SOURCE_REPOSITORY:
        current = set(
            _open_repository_bindings(
                conn, item.arxiv_id, int(item.target_version or 0)
            )
        )
        completed = set(item.completed_bindings)
        todo = [
            b
            for b in item.bindings
            if b in current and b not in completed
        ]
        if not todo:
            return "declaration_missing", None
        if requested_binding is not None:
            if requested_binding not in todo:
                return "declaration_missing", None
            todo = [requested_binding]
        else:
            already = {
                (grant.association_id, grant.repo_key)
                for grant in item.send_grants
                if grant.lease_token == item.lease_token
                and grant.token in item.send_tokens
            }
            unbound = [b for b in todo if b not in already]
            if not unbound:
                return "binding_unavailable", None
            todo = unbound
        states = _repository_binding_states(
            conn, item, tuple(todo), now_ms=now_ms, policy=policy
        )
        ready = [b for b in todo if states[b][0] == "ready"]
        if not ready:
            waits = [
                int(states[b][1])
                for b in todo
                if states[b][0] == "wait"
                and states[b][1] is not None
            ]
            if waits:
                return "provider_wait", min(waits)
            return "binding_unavailable", None
    wait_until = provider_wait_until(conn, provider, now_ms)
    if wait_until is not None:
        from quality.storage import get_provider_state

        provider_state = get_provider_state(conn, provider)
        if (
            provider_state is not None
            and provider_state.health == "paused"
        ):
            return "provider_paused", int(wait_until)
        return "provider_wait", int(wait_until)
    budget = state.budgets.get(provider)
    if budget is not None and int(budget.used) >= int(budget.limit):
        return "budget_stopped", None
    return "not_admitted", None


def _dispatch_grant_allowed(
    conn: sqlite3.Connection,
    *,
    run_id: str,
    work_id: str,
    owner_id: str,
    lease_token: int,
    provider: str,
    grant: WorkerSendGrant,
    now_ms: int,
    policy: FreshnessPolicy,
) -> bool:
    if now_ms >= grant.lease_expires_at_ms:
        return False
    policy = _effective_policy_snapshot(conn, policy)
    state = _load_run_state(conn, run_id)
    if state.retired or state.successor_run_id is not None:
        return False
    item = next(
        (entry for entry in state.items if entry.work_id == work_id), None
    )
    if (
        item is None
        or item.status != WORK_STATUS_LEASED
        or item.lease_token != lease_token
        or item.lease_owner != owner_id
        or item.lease_expires_at_ms is None
        or now_ms >= item.lease_expires_at_ms
    ):
        return False
    if provider != item.provider:
        return False
    if (
        grant.lease_token != lease_token
        or grant.provider != provider
        or grant.arxiv_id != item.arxiv_id
    ):
        return False
    if item.source == SOURCE_CITATION:
        if grant.version is not None:
            return False
    elif grant.version != item.target_version:
        return False
    if _subject_error(conn, item) is not None:
        return False
    if grant.token not in item.send_tokens:
        return False
    if item.source == SOURCE_REPOSITORY:
        if grant.association_id is None or grant.repo_key is None:
            return False
        binding = (grant.association_id, grant.repo_key)
        current = set(
            _open_repository_bindings(
                conn, item.arxiv_id, int(item.target_version or 0)
            )
        )
        if binding not in current or binding in set(item.completed_bindings):
            return False
        states = _repository_binding_states(
            conn, item, (binding,), now_ms=now_ms, policy=policy
        )
        if states.get(binding, ("", None))[0] != "ready":
            return False
    elif grant.association_id is not None or grant.repo_key is not None:
        return False
    if provider_wait_until(conn, provider, now_ms) is not None:
        return False
    return True


def _mark_worker_send_dispatched(
    conn: sqlite3.Connection,
    *,
    run_id: str,
    work_id: str,
    owner_id: str,
    lease_token: int,
    token: int,
    provider: str,
    clock: Callable[[], int],
    lease_expires_at_ms: int | None,
    policy: FreshnessPolicy,
    deadline_mono: float,
) -> WorkerSendGrant | None:
    if lease_expires_at_ms is None or deadline_mono <= time.monotonic():
        return None
    result_box: list[WorkerSendGrant | None] = [None]
    try:
        with write_tx(conn, deadline_mono=deadline_mono):
            now_ms = clock()
            state = _load_run_state(conn, run_id)
            if state.retired or state.successor_run_id is not None:
                return None
            item = next(
                (entry for entry in state.items if entry.work_id == work_id), None
            )
            if (
                item is None
                or item.status != WORK_STATUS_LEASED
                or item.lease_token != lease_token
                or item.lease_owner != owner_id
                or item.lease_expires_at_ms is None
                or now_ms >= item.lease_expires_at_ms
            ):
                return None
            grant = next(
                (
                    entry
                    for entry in item.send_grants
                    if entry.token == int(token)
                    and entry.lease_token == lease_token
                ),
                None,
            )
            if grant is None or grant.dispatched_at_ms is not None:
                return None
            if not _dispatch_grant_allowed(
                conn,
                run_id=run_id,
                work_id=work_id,
                owner_id=owner_id,
                lease_token=lease_token,
                provider=provider,
                grant=grant,
                now_ms=now_ms,
                policy=policy,
            ):
                return None
            dispatched = replace(grant, dispatched_at_ms=int(now_ms))
            updated_item = replace(
                item,
                send_grants=tuple(
                    dispatched if entry.token == int(token) else entry
                    for entry in item.send_grants
                ),
                updated_at_ms=now_ms,
            )
            _write_work(conn, updated_item)
            new_items = tuple(
                updated_item if entry.work_id == work_id else entry
                for entry in state.items
            )
            _write_meta(
                conn,
                replace(state, items=new_items, updated_at_ms=now_ms),
            )
            result_box[0] = dispatched
    except sqlite3.OperationalError:
        return None
    return result_box[0]


def _mark_worker_send_started(
    conn: sqlite3.Connection,
    *,
    run_id: str,
    work_id: str,
    owner_id: str,
    lease_token: int,
    token: int,
    provider: str,
    clock: Callable[[], int],
    lease_expires_at_ms: int | None,
    policy: FreshnessPolicy,
    deadline_mono: float,
) -> WorkerSendGrant | None:
    if lease_expires_at_ms is None or deadline_mono <= time.monotonic():
        return None
    result_box: list[WorkerSendGrant | None] = [None]
    try:
        with write_tx(conn, deadline_mono=deadline_mono):
            now_ms = clock()
            state = _load_run_state(conn, run_id)
            if state.retired or state.successor_run_id is not None:
                return None
            item = next(
                (entry for entry in state.items if entry.work_id == work_id), None
            )
            if (
                item is None
                or item.status != WORK_STATUS_LEASED
                or item.lease_token != lease_token
                or item.lease_owner != owner_id
                or item.lease_expires_at_ms is None
                or now_ms >= item.lease_expires_at_ms
            ):
                return None
            grant = next(
                (
                    entry
                    for entry in item.send_grants
                    if entry.token == int(token)
                    and entry.lease_token == lease_token
                ),
                None,
            )
            if (
                grant is None
                or grant.dispatched_at_ms is None
                or grant.started_at_ms is not None
            ):
                return None
            if not _dispatch_grant_allowed(
                conn,
                run_id=run_id,
                work_id=work_id,
                owner_id=owner_id,
                lease_token=lease_token,
                provider=provider,
                grant=grant,
                now_ms=now_ms,
                policy=policy,
            ):
                return None
            started = replace(grant, started_at_ms=int(now_ms))
            updated_item = replace(
                item,
                send_grants=tuple(
                    started if entry.token == int(token) else entry
                    for entry in item.send_grants
                ),
                updated_at_ms=now_ms,
            )
            _write_work(conn, updated_item)
            new_items = tuple(
                updated_item if entry.work_id == work_id else entry
                for entry in state.items
            )
            _write_meta(
                conn,
                replace(state, items=new_items, updated_at_ms=now_ms),
            )
            result_box[0] = started
    except sqlite3.OperationalError:
        return None
    return result_box[0]


def _revoke_worker_send(
    conn: sqlite3.Connection,
    *,
    run_id: str,
    work_id: str,
    owner_id: str,
    lease_token: int,
    token: int,
    now_ms: int,
    deadline_mono: float | None = None,
    allow_started: bool = False,
) -> bool:
    effective_deadline = (
        deadline_mono if deadline_mono is not None else _revocation_deadline()
    )
    try:
        with write_tx(conn, deadline_mono=effective_deadline):
            state = _load_run_state(conn, run_id)
            item = next(
                (entry for entry in state.items if entry.work_id == work_id), None
            )
            if item is None:
                return False
            if item.lease_owner != owner_id or item.lease_token != lease_token:
                return False
            if int(token) not in item.send_tokens:
                return False
            target_grant = next(
                (g for g in item.send_grants if g.token == int(token)), None
            )
            if target_grant is None:
                return False
            if target_grant.started_at_ms is not None and not allow_started:
                return False
            remaining_tokens = tuple(t for t in item.send_tokens if t != int(token))
            remaining_grants = tuple(
                grant for grant in item.send_grants if grant.token != int(token)
            )
            if len(remaining_grants) != len(remaining_tokens):
                return False
            budget = state.budgets[item.provider]
            if budget.used <= 0:
                return False
            updated_item = replace(
                item,
                send_tokens=remaining_tokens,
                send_grants=remaining_grants,
                updated_at_ms=now_ms,
            )
            updated_budget = replace(
                budget,
                used=budget.used - 1,
                updated_at_ms=now_ms,
            )
            _write_budget_for_run(conn, run_id, updated_budget)
            _write_work(conn, updated_item)
            new_items = tuple(
                updated_item if entry.work_id == work_id else entry
                for entry in state.items
            )
            _write_meta(
                conn,
                replace(
                    state,
                    items=new_items,
                    budgets={**state.budgets, item.provider: updated_budget},
                    updated_at_ms=now_ms,
                ),
            )
            return True
    except sqlite3.OperationalError:
        return False


def _cleared_lease(item: WorkerWorkItem, now_ms: int, **changes: Any) -> WorkerWorkItem:
    return replace(
        item,
        lease_owner=None,
        lease_token=None,
        lease_expires_at_ms=None,
        updated_at_ms=now_ms,
        **changes,
    )


def _apply_result(
    conn: sqlite3.Connection,
    state: WorkerRunState,
    item: WorkerWorkItem,
    result: WorkerFetchResult,
    *,
    now_ms: int,
    policy: FreshnessPolicy,
) -> WorkerWorkItem:
    outcome = result.outcome
    if outcome in TERMINAL_WORK_OUTCOMES:
        last_outcome = outcome
        error_class = (
            None
            if outcome
            in (
                WORK_OUTCOME_ACCEPTED,
                WORK_OUTCOME_FRESH,
                WORK_OUTCOME_TERMINAL,
                WORK_OUTCOME_NO_RECORD,
            )
            else result.error_class
        )
        return _cleared_lease(
            item,
            now_ms,
            status=WORK_STATUS_TERMINAL,
            last_outcome=last_outcome,
            next_retry_at=None,
            completed_at_ms=now_ms,
            error_class=error_class,
        )
    if outcome == WORK_OUTCOME_PROVIDER_PAUSED:
        next_retry = result.next_retry_at
        if result.provider_outcome is not None:
            wait_until = provider_wait_until(conn, item.provider, now_ms)
            if next_retry is None:
                next_retry = wait_until or (
                    now_ms
                    + (
                        result.retry_after_ms
                        if result.retry_after_ms is not None
                        else state.retry_delay_ms
                    )
                )
            elif wait_until is not None:
                next_retry = max(next_retry, wait_until)
        if next_retry is None:
            next_retry = now_ms + (
                result.retry_after_ms
                if result.retry_after_ms is not None
                else state.retry_delay_ms
            )
        return _cleared_lease(
            item,
            now_ms,
            status=WORK_STATUS_RETRY_WAIT,
            last_outcome=WORK_OUTCOME_PROVIDER_PAUSED,
            next_retry_at=next_retry,
            completed_at_ms=None,
            error_class=result.error_class,
        )
    if outcome == WORK_OUTCOME_BUDGET_STOPPED:
        next_retry = result.next_retry_at
        if next_retry is None:
            delay = (
                result.retry_after_ms
                if result.retry_after_ms is not None
                else state.budget_retry_ms
            )
            next_retry = now_ms + delay
        return _cleared_lease(
            item,
            now_ms,
            status=WORK_STATUS_RETRY_WAIT,
            last_outcome=WORK_OUTCOME_BUDGET_STOPPED,
            next_retry_at=next_retry,
            completed_at_ms=None,
            error_class=result.error_class,
        )
    next_retry = result.next_retry_at
    if next_retry is None:
        delay = (
            result.retry_after_ms
            if result.retry_after_ms is not None
            else state.retry_delay_ms
        )
        next_retry = now_ms + delay
    last_outcome = (
        WORK_OUTCOME_RETRYABLE
        if outcome == WORK_OUTCOME_RETRYABLE
        else WORK_OUTCOME_FAILED
    )
    return _cleared_lease(
        item,
        now_ms,
        status=WORK_STATUS_RETRY_WAIT,
        last_outcome=last_outcome,
        next_retry_at=next_retry,
        completed_at_ms=None,
        error_class=result.error_class or "failed",
    )


def _settle_claim(
    conn: sqlite3.Connection,
    *,
    run_id: str,
    owner_id: str,
    lease_token: int,
    work_id: str,
    result: Any,
    clock: Callable[[], int],
    policy: FreshnessPolicy,
    prepared_observations: dict[int, PreparedArxivObservation | None] | None = None,
) -> tuple[str, WorkerWorkItem | None]:
    try:
        with write_tx(conn):
            now_ms = clock()
            state = _load_run_state(conn, run_id)
            if state.retired or state.successor_run_id is not None:
                return "discarded", None
            policy = _effective_policy_snapshot(conn, policy)
            item = next(
                (entry for entry in state.items if entry.work_id == work_id),
                None,
            )
            if (
                item is None
                or item.status != WORK_STATUS_LEASED
                or item.lease_token != lease_token
                or item.lease_owner != owner_id
                or item.lease_expires_at_ms is None
                or item.lease_expires_at_ms <= now_ms
            ):
                return "discarded", None
            normalized = _normalize_result(result, state.retry_delay_ms)
            if normalized.error_class == "invalid_result":
                raise _SettlementCommitFailed("invalid_result")
            budgets = dict(state.budgets)
            item, _refunded = _refund_undispatched_grants(
                conn, run_id, item, budgets, now_ms
            )
            current_bindings: set[tuple[int, str]] | None = None
            subject_error = _subject_error(conn, item)
            if item.source == SOURCE_REPOSITORY:
                current_bindings = set(
                    _open_repository_bindings(
                        conn, item.arxiv_id, int(item.target_version or 0)
                    )
                )
                if not item.bindings or any(
                    binding not in current_bindings for binding in item.bindings
                ):
                    subject_error = WORK_OUTCOME_DECLARATION_MISSING
                elif normalized.completed_bindings is not None and any(
                    binding not in current_bindings
                    or binding not in item.bindings
                    for binding in normalized.completed_bindings
                ):
                    raise _SettlementCommitFailed("commit_mismatch")
            elif normalized.completed_bindings:
                raise _SettlementCommitFailed("commit_mismatch")
            if subject_error is not None:
                terminal = _cleared_lease(
                    item,
                    now_ms,
                    status=WORK_STATUS_TERMINAL,
                    last_outcome=subject_error,
                    next_retry_at=None,
                    completed_at_ms=now_ms,
                    error_class=None,
                )
                _write_work(conn, terminal)
                new_items = tuple(
                    terminal if entry.work_id == work_id else entry
                    for entry in state.items
                )
                _write_meta(
                    conn,
                    replace(state, items=new_items, updated_at_ms=now_ms),
                )
                return "settled", terminal
            grants = tuple(
                grant
                for grant in item.send_grants
                if grant.lease_token == lease_token
            )
            validated, settled_bindings = _validate_settlements(
                item,
                normalized,
                grants,
                now_ms,
                prepared_observations=prepared_observations,
            )
            try:
                _persist_settlements(
                    conn, item, normalized, validated, policy=policy
                )
            except _SettlementCommitFailed:
                raise
            except Exception as exc:
                raise _SettlementCommitFailed("commit_failed") from exc
            completed = set(item.completed_bindings)
            equalized_for_apply = normalized
            if item.source == SOURCE_REPOSITORY:
                if normalized.completed_bindings:
                    completed.update(normalized.completed_bindings)
                completed.update(settled_bindings)
                if current_bindings is not None:
                    completed = {
                        binding
                        for binding in completed
                        if binding in current_bindings
                    }
                remaining = [
                    binding
                    for binding in sorted(current_bindings or ())
                    if binding not in completed
                ]
                if remaining:
                    states = _repository_binding_states(
                        conn,
                        item,
                        tuple(remaining),
                        now_ms=now_ms,
                        policy=policy,
                    )
                    waiting = [
                        int(states[binding][1])
                        for binding in remaining
                        if states[binding][0] == "wait"
                        and states[binding][1] is not None
                    ]
                    ready_remaining = any(
                        states[binding][0] == "ready"
                        for binding in remaining
                    )
                    only_fresh = all(
                        states[binding][0] == "fresh"
                        for binding in remaining
                    )
                    if only_fresh:
                        completed.update(remaining)
                    elif (
                        equalized_for_apply.outcome == WORK_OUTCOME_ACCEPTED
                    ):
                        raise _SettlementCommitFailed("commit_mismatch")
                    elif equalized_for_apply.outcome in TERMINAL_WORK_OUTCOMES:
                        next_retry = (
                            now_ms if ready_remaining else min(waiting)
                        )
                        equalized_for_apply = replace(
                            equalized_for_apply,
                            outcome=WORK_OUTCOME_RETRYABLE,
                            error_class="retry_wait",
                            next_retry_at=next_retry,
                            retry_after_ms=None,
                        )
                    elif (
                        equalized_for_apply.outcome == WORK_OUTCOME_RETRYABLE
                        and not ready_remaining
                        and waiting
                    ):
                        equalized_for_apply = replace(
                            equalized_for_apply,
                            next_retry_at=min(waiting),
                        )
                merged_completed = tuple(sorted(completed))
            else:
                merged_completed = ()
            item_for_apply = replace(item, completed_bindings=merged_completed)
            updated = _apply_result(
                conn,
                state,
                item_for_apply,
                equalized_for_apply,
                now_ms=now_ms,
                policy=policy,
            )
            _write_work(conn, updated)
            new_items = tuple(
                updated if entry.work_id == work_id else entry
                for entry in state.items
            )
            _write_meta(
                conn,
                replace(state, items=new_items, updated_at_ms=now_ms),
            )
            return "settled", updated
    except _SettlementCommitFailed as exc:
        return _mark_commit_failed(
            conn,
            run_id=run_id,
            owner_id=owner_id,
            lease_token=lease_token,
            work_id=work_id,
            clock=clock,
            error_class=exc.error_class,
        )

def _mark_commit_failed(
    conn: sqlite3.Connection,
    *,
    run_id: str,
    owner_id: str,
    lease_token: int,
    work_id: str,
    clock: Callable[[], int],
    error_class: str,
) -> tuple[str, WorkerWorkItem | None]:
    with write_tx(conn):
        now_ms = clock()
        state = _load_run_state(conn, run_id)
        item = next(
            (entry for entry in state.items if entry.work_id == work_id),
            None,
        )
        if (
            item is None
            or item.status != WORK_STATUS_LEASED
            or item.lease_token != lease_token
            or item.lease_owner != owner_id
            or item.lease_expires_at_ms is None
            or item.lease_expires_at_ms <= now_ms
        ):
            return "discarded", None
        safe_class = (
            error_class
            if _ERROR_CLASS_RE.fullmatch(error_class) is not None
            else "commit_failed"
        )
        updated = _cleared_lease(
            item,
            now_ms,
            status=WORK_STATUS_RETRY_WAIT,
            last_outcome=WORK_OUTCOME_FAILED,
            next_retry_at=now_ms + state.retry_delay_ms,
            completed_at_ms=None,
            error_class=safe_class,
        )
        _write_work(conn, updated)
        new_items = tuple(
            updated if entry.work_id == work_id else entry
            for entry in state.items
        )
        _write_meta(
            conn,
            replace(state, items=new_items, updated_at_ms=now_ms),
        )
        return "settled", updated


_HANDLER_TIMEOUT = object()


class _WorkerDeadlineExceeded(BaseException):
    pass


def _handler_timeout_result() -> WorkerFetchResult:
    return WorkerFetchResult(
        outcome=WORK_OUTCOME_RETRYABLE,
        error_class="deadline_exceeded",
        retry_after_ms=DEFAULT_RETRY_DELAY_MS,
    )


def _run_handler_with_deadline(
    ctx: WorkerContext, handler: WorkerSourceHandler
) -> WorkerFetchResult:
    """Invoke a handler under the same monotonic deadline as its send leases."""
    import threading

    deadline = ctx.dispatch_deadline_mono
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        return _handler_timeout_result()
    if threading.current_thread() is threading.main_thread():
        import signal

        if hasattr(signal, "SIGALRM") and hasattr(signal, "setitimer"):
            previous_handler = signal.getsignal(signal.SIGALRM)

            def _interrupt_deadline(signum: int, frame: Any) -> None:
                raise _WorkerDeadlineExceeded()

            signal.signal(signal.SIGALRM, _interrupt_deadline)
            signal.setitimer(signal.ITIMER_REAL, max(0.001, remaining))
            try:
                try:
                    return handler(ctx)
                except _WorkerDeadlineExceeded:
                    return _handler_timeout_result()
                except BaseException as exc:
                    if not isinstance(exc, Exception):
                        raise
                    return WorkerFetchResult(
                        outcome=WORK_OUTCOME_FAILED,
                        error_class="handler_error",
                    )
            finally:
                signal.setitimer(signal.ITIMER_REAL, 0)
                signal.signal(signal.SIGALRM, previous_handler)
    from quality.worker_handler import run_handler_in_child

    return run_handler_in_child(ctx, handler, deadline_mono=deadline)


def run_quality_worker(
    conn: sqlite3.Connection,
    *,
    store_dir: str | os.PathLike[str] | None = None,
    handlers: Mapping[str, WorkerSourceHandler],
    run_id: str = "default",
    owner_id: str | None = None,
    now_ms: int | None = None,
    clock_ms: Callable[[], int] | None = None,
    max_claims: int = MAX_WORK_ITEMS,
    policy: FreshnessPolicy | None = None,
) -> WorkerRunResult:
    """Claim and settle ready per-source work without opening core or publication writes."""
    run_id = _validate_run_id(run_id)
    if not isinstance(handlers, Mapping):
        raise WorkerError("handlers must be a mapping")
    normalized_handlers: dict[str, WorkerSourceHandler] = {}
    for source, handler in handlers.items():
        if source not in WORK_SOURCES:
            raise WorkerError(f"unknown worker source handler: {source!r}")
        if not callable(handler):
            raise WorkerError(f"handler for {source!r} must be callable")
        normalized_handlers[source] = handler
    max_claims_value = _validate_int(
        max_claims, "max_claims", minimum=1, maximum=MAX_WORK_ITEMS
    )
    clock = _resolve_clock(now_ms=now_ms, clock_ms=clock_ms)
    if owner_id is None:
        owner_id_value = f"worker-{os.getpid()}-{uuid.uuid4().hex[:12]}"
    else:
        owner_id_value = _validate_owner_id(owner_id)
    resolved_store = str(get_store_dir(store_dir))
    if conn.in_transaction:
        raise WorkerError("worker connection must not have an open transaction")
    _load_run_state(conn, run_id)
    from quality.publication_state import resolve_effective_policy

    effective_policy, _changed = resolve_effective_policy(
        conn, policy, persist=False
    )
    policy = effective_policy
    claimed_count = 0
    settled_count = 0
    discarded_count = 0
    for _ in range(max_claims_value):
        now = clock()
        ctx = _claim_next_work(
            conn,
            run_id=run_id,
            owner_id=owner_id_value,
            now_ms=now,
            clock=clock,
            store_dir=resolved_store,
            policy=policy,
        )
        if ctx is None:
            break
        if conn.in_transaction:
            raise WorkerError("worker claim left an open transaction")
        claimed_count += 1
        if (
            ctx.item.lease_expires_at_ms is not None
            and clock() >= ctx.item.lease_expires_at_ms
        ):
            result: Any = WorkerFetchResult(
                outcome=WORK_OUTCOME_FAILED,
                error_class="lease_expired",
            )
        else:
            handler = normalized_handlers.get(ctx.item.source)
            if handler is None:
                result = WorkerFetchResult(
                    outcome=WORK_OUTCOME_FAILED,
                    error_class="handler_missing",
                )
            else:
                result = _run_handler_with_deadline(ctx, handler)
        if conn.in_transaction:
            raise WorkerError("worker handler left an open transaction")
        prepared_preview = _normalize_result(result, DEFAULT_RETRY_DELAY_MS)
        prepared_observations = _prepare_settlement_observations(
            ctx.item, prepared_preview
        )
        status, _item = _settle_claim(
            conn,
            run_id=run_id,
            owner_id=owner_id_value,
            lease_token=ctx.lease_token,
            work_id=ctx.item.work_id,
            result=result,
            clock=clock,
            policy=policy,
            prepared_observations=prepared_observations,
        )
        if status == "settled":
            settled_count += 1
        else:
            discarded_count += 1
    final_state = inspect_worker_run(conn, run_id)
    return WorkerRunResult(
        run_id=run_id,
        owner_id=owner_id_value,
        claimed_count=claimed_count,
        settled_count=settled_count,
        discarded_count=discarded_count,
        state=final_state,
    )
