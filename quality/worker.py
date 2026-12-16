"""Resumable per-source quality worker execution over frozen target state."""

from __future__ import annotations

import os
import sqlite3
import uuid
from dataclasses import replace
from typing import Any, Callable, Mapping

from quality.eligibility import DEFAULT_FRESHNESS_POLICY, FreshnessPolicy
from quality.models import (
    GITHUB_SOURCE,
    KNOWN_PROVIDERS,
    PROVIDER_AUTH_FAILURE,
    PROVIDER_MALFORMED,
    PROVIDER_NETWORK_ERROR,
    PROVIDER_PROTOCOL_ERROR,
    PROVIDER_RATE_LIMITED,
    PROVIDER_SERVER_ERROR,
    PROVIDER_TIMEOUT,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.outcomes import canonical_repository_from_identity
from quality.storage import (
    allocate_fetch_token,
    find_open_repository_declarations,
    provider_wait_until,
    record_provider_failure,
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
    inspect_worker_run,
)
from storage.config import get_store_dir
from storage.db import write_tx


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
    all_fresh = True
    for _association_id, repo_key in todo:
        row = conn.execute(
            """SELECT observed_at
               FROM quality_repository_observations
               WHERE repo_key=?
               ORDER BY fetch_token DESC, observation_id DESC
               LIMIT 1""",
            (repo_key,),
        ).fetchone()
        if row is None or now_ms >= int(row["observed_at"]) + policy.repository_freshness_ms:
            all_fresh = False
            break
    if all_fresh:
        meta = conn.execute(
            """SELECT observed_at
               FROM quality_arxiv_metadata_observations
               WHERE arxiv_id=? AND version=?
                 AND identity_provenance='verified_exact'
               ORDER BY fetch_token DESC, observation_id DESC
               LIMIT 1""",
            (item.arxiv_id, item.target_version),
        ).fetchone()
        if (
            meta is not None
            and now_ms
            < int(meta["observed_at"]) + policy.arxiv_metadata_freshness_ms
        ):
            return ("fresh", None, None)
    retry_until: int | None = None
    all_waiting = True
    for _association_id, repo_key in todo:
        attempt = conn.execute(
            """SELECT next_retry_at
               FROM quality_repository_attempts
               WHERE repo_key=?""",
            (repo_key,),
        ).fetchone()
        if (
            attempt is None
            or attempt["next_retry_at"] is None
            or now_ms >= int(attempt["next_retry_at"])
        ):
            all_waiting = False
            break
        retry_value = int(attempt["next_retry_at"])
        retry_until = retry_value if retry_until is None else max(retry_until, retry_value)
    if all_waiting and retry_until is not None:
        return ("retry", retry_until, "retry_wait")
    return None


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
                        completed_at_ms=now_ms,
                        error_class=None,
                        updated_at_ms=now_ms,
                    )
                    items[idx] = updated
                    by_id[updated.work_id] = updated
                    modified.append(updated)
                    continue
                bindings = open_bindings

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


def _consume_worker_send(
    conn: sqlite3.Connection,
    *,
    run_id: str,
    work_id: str,
    owner_id: str,
    lease_token: int,
    provider: str,
    clock: Callable[[], int],
) -> tuple[int, int] | None:
    if provider not in KNOWN_PROVIDERS:
        raise WorkerError(f"unknown provider: {provider!r}")
    with write_tx(conn):
        now_ms = clock()
        state = _load_run_state(conn, run_id)
        item = next((entry for entry in state.items if entry.work_id == work_id), None)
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
        if item.source == SOURCE_REPOSITORY:
            current = set(
                _open_repository_bindings(
                    conn, item.arxiv_id, int(item.target_version or 0)
                )
            )
            if not item.bindings or any(binding not in current for binding in item.bindings):
                return None
        if provider_wait_until(conn, provider, now_ms) is not None:
            return None
        budget = state.budgets[provider]
        if budget.used >= budget.limit:
            return None
        fetch_token = allocate_fetch_token(conn, now_ms)
        updated_item = replace(
            item,
            send_tokens=item.send_tokens + (int(fetch_token),),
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
        return int(fetch_token), now_ms


def _normalize_result(result: Any, retry_delay_ms: int) -> WorkerFetchResult:
    def invalid() -> WorkerFetchResult:
        return WorkerFetchResult(
            outcome=WORK_OUTCOME_FAILED,
            error_class="invalid_result",
            retry_after_ms=retry_delay_ms,
        )

    if not isinstance(result, WorkerFetchResult):
        return invalid()
    outcome = result.outcome
    if not isinstance(outcome, str) or outcome not in WORK_OUTCOMES:
        return invalid()
    commit = result.commit
    if commit is not None and not callable(commit):
        return invalid()
    provider_outcome = result.provider_outcome
    if provider_outcome is not None and (
        not isinstance(provider_outcome, str)
        or provider_outcome not in PROVIDER_FAILURE_OUTCOMES
    ):
        return invalid()
    retry_after = result.retry_after_ms
    if retry_after is not None:
        try:
            retry_after = _validate_int(
                retry_after,
                "retry_after_ms",
                minimum=0,
                maximum=MAX_WORKER_DELAY_MS,
            )
        except WorkerError:
            return invalid()
    next_retry = result.next_retry_at
    if next_retry is not None:
        try:
            next_retry = _validate_int(next_retry, "next_retry_at", minimum=0)
        except WorkerError:
            return invalid()
    fetch_token = result.fetch_token
    if fetch_token is not None:
        try:
            fetch_token = _validate_int(fetch_token, "fetch_token", minimum=1)
        except WorkerError:
            return invalid()
    received_at_ms = result.received_at_ms
    if received_at_ms is not None:
        try:
            received_at_ms = _validate_int(
                received_at_ms, "received_at_ms", minimum=0
            )
        except WorkerError:
            return invalid()
    completed_bindings: tuple[tuple[int, str], ...] | None = None
    if result.completed_bindings is not None:
        raw_completed = result.completed_bindings
        if not isinstance(raw_completed, (list, tuple)):
            return invalid()
        completed_list: list[tuple[int, str]] = []
        for pair in raw_completed:
            if not isinstance(pair, (list, tuple)) or len(pair) != 2:
                return invalid()
            try:
                assoc_id = _validate_int(
                    pair[0], "completed binding association_id", minimum=1
                )
            except WorkerError:
                return invalid()
            repo_key = pair[1]
            if (
                not isinstance(repo_key, str)
                or canonical_repository_from_identity(repo_key) is None
            ):
                return invalid()
            completed_list.append((assoc_id, repo_key))
        if len(set(completed_list)) != len(completed_list):
            return invalid()
        completed_bindings = tuple(sorted(completed_list))
    error_class = result.error_class
    if error_class is not None and (
        not isinstance(error_class, str)
        or _ERROR_CLASS_RE.fullmatch(error_class) is None
    ):
        error_class = "failed"
    return WorkerFetchResult(
        outcome=outcome,
        commit=commit,
        provider_outcome=provider_outcome,
        retry_after_ms=retry_after,
        next_retry_at=next_retry,
        error_class=error_class,
        fetch_token=fetch_token,
        received_at_ms=received_at_ms,
        completed_bindings=completed_bindings,
    )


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
            record_provider_failure(
                conn,
                provider=item.provider,
                outcome=result.provider_outcome,
                now_ms=now_ms,
                retry_after_ms=result.retry_after_ms,
                error_class=result.error_class,
                policy=policy,
            )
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


def _token_evidence_committed(
    conn: sqlite3.Connection, item: WorkerWorkItem, fetch_token: int
) -> bool:
    if item.source == SOURCE_CITATION:
        row = conn.execute(
            """SELECT 1 FROM quality_citation_observations
               WHERE arxiv_id=? AND provider=? AND fetch_token=?
               LIMIT 1""",
            (item.arxiv_id, item.provider, int(fetch_token)),
        ).fetchone()
        return row is not None
    if item.source == SOURCE_ARXIV:
        row = conn.execute(
            """SELECT 1 FROM quality_arxiv_metadata_observations
               WHERE arxiv_id=? AND version=? AND source='arxiv'
                 AND fetch_token=?
               LIMIT 1""",
            (item.arxiv_id, item.target_version, int(fetch_token)),
        ).fetchone()
        return row is not None
    uncompleted = [
        binding
        for binding in item.bindings
        if binding not in item.completed_bindings
    ]
    if not uncompleted:
        return False
    for _association_id, repo_key in uncompleted:
        row = conn.execute(
            """SELECT 1 FROM quality_repository_observations
               WHERE repo_key=? AND fetch_token=?
               LIMIT 1""",
            (repo_key, int(fetch_token)),
        ).fetchone()
        if row is None:
            return False
    return True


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
) -> tuple[str, WorkerWorkItem | None]:
    try:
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
            normalized = _normalize_result(result, state.retry_delay_ms)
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
                    raise _SettlementCommitFailed("commit_token_mismatch")
            elif normalized.completed_bindings:
                raise _SettlementCommitFailed("commit_token_mismatch")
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
            if (
                normalized.fetch_token is not None
                and normalized.fetch_token not in item.send_tokens
            ):
                raise _SettlementCommitFailed("commit_token_mismatch")
            if normalized.outcome == WORK_OUTCOME_ACCEPTED:
                if normalized.commit is None:
                    raise _SettlementCommitFailed("commit_missing")
                if (
                    normalized.fetch_token is None
                    or normalized.received_at_ms is None
                ):
                    raise _SettlementCommitFailed("commit_token_mismatch")
            elif normalized.commit is not None:
                if (
                    normalized.fetch_token is None
                    or normalized.fetch_token not in item.send_tokens
                ):
                    raise _SettlementCommitFailed("commit_token_mismatch")
            if normalized.commit is not None:
                try:
                    commit_result = normalized.commit(conn)
                except Exception as exc:
                    raise _SettlementCommitFailed("commit_failed") from exc
                if (
                    commit_result is not None
                    and getattr(commit_result, "accepted", None) is False
                ):
                    raise _SettlementCommitFailed("commit_rejected")
                if normalized.outcome == WORK_OUTCOME_ACCEPTED and getattr(
                    commit_result, "accepted", None
                ) is not True:
                    raise _SettlementCommitFailed("commit_rejected")
            if normalized.outcome == WORK_OUTCOME_ACCEPTED:
                token = normalized.fetch_token
                if token is None or not _token_evidence_committed(
                    conn, item, token
                ):
                    raise _SettlementCommitFailed("commit_mismatch")
            completed = set(item.completed_bindings)
            if normalized.completed_bindings:
                completed.update(normalized.completed_bindings)
            if normalized.outcome == WORK_OUTCOME_ACCEPTED:
                if item.source == SOURCE_REPOSITORY:
                    completed.update(item.bindings)
            if item.source == SOURCE_REPOSITORY:
                if current_bindings is not None:
                    completed = {
                        binding
                        for binding in completed
                        if binding in current_bindings
                    }
                merged_completed = tuple(sorted(completed))
            else:
                merged_completed = ()
            item_for_apply = replace(
                item, completed_bindings=merged_completed
            )
            updated = _apply_result(
                conn,
                state,
                item_for_apply,
                normalized,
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
    policy: FreshnessPolicy = DEFAULT_FRESHNESS_POLICY,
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
        handler = normalized_handlers.get(ctx.item.source)
        if handler is None:
            result: Any = WorkerFetchResult(
                outcome=WORK_OUTCOME_FAILED,
                error_class="handler_missing",
            )
        else:
            try:
                result = handler(ctx)
            except Exception:
                result = WorkerFetchResult(
                    outcome=WORK_OUTCOME_FAILED,
                    error_class="handler_error",
                )
        if conn.in_transaction:
            raise WorkerError("worker handler left an open transaction")
        status, _item = _settle_claim(
            conn,
            run_id=run_id,
            owner_id=owner_id_value,
            lease_token=ctx.lease_token,
            work_id=ctx.item.work_id,
            result=result,
            clock=clock,
            policy=policy,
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
