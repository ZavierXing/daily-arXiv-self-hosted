"""Worker run initialization and binding validators over frozen target sets."""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from dataclasses import replace
from typing import Any, Callable, Iterator, Mapping

from quality.worker_state import (
    DEFAULT_BUDGET_RETRY_MS,
    DEFAULT_LEASE_MS,
    DEFAULT_RETRY_DELAY_MS,
    KNOWN_PROVIDERS,
    MAX_TARGET_SET_SIZE,
    WorkerBudgetState,
    WorkerError,
    WorkerRunState,
    WorkerStateError,
    TargetSetError,
    _load_run_state,
    _meta_key,
    _normalize_budgets,
    _resolve_clock,
    _run_prefix,
    _validate_delay_ms,
    _validate_run_id,
    _work_items_from_target_set,
    _write_budget_for_run,
    _write_meta,
    _write_targets_snapshot,
    _write_work,
    deserialize_target_set,
    load_target_set,
    serialize_target_set,
)
from storage.db import write_tx


@contextmanager
def _write_scope(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    if conn.in_transaction:
        yield conn
        return
    with write_tx(conn):
        yield conn


def _validate_binding_pair(
    *,
    binding: Any = None,
    association_id: int | None = None,
    repo_key: str | None = None,
) -> tuple[int, str] | None:
    if binding is not None:
        if (
            not isinstance(binding, (tuple, list))
            or len(binding) != 2
            or isinstance(binding[0], bool)
            or not isinstance(binding[0], int)
            or not isinstance(binding[1], str)
        ):
            raise WorkerError("binding must be an (association_id, repo_key) pair")
        return (int(binding[0]), str(binding[1]))
    if association_id is not None or repo_key is not None:
        if (
            association_id is None
            or repo_key is None
            or isinstance(association_id, bool)
            or not isinstance(association_id, int)
            or not isinstance(repo_key, str)
        ):
            raise WorkerError(
                "association_id and repo_key must be provided together"
            )
        return (int(association_id), str(repo_key))
    return None


def _initialize_worker_run_locked(
    conn: sqlite3.Connection,
    target_set: TargetSet,
    *,
    run_id: str,
    lease: int,
    retry: int,
    budget_retry: int,
    normalized_budgets: dict[str, int],
    clock: Callable[[], int],
) -> WorkerRunState:
    meta_row = conn.execute(
        "SELECT 1 FROM schema_meta WHERE key=?", (_meta_key(run_id),)
    ).fetchone()
    if meta_row is not None:
        existing = _load_run_state(conn, run_id)
        existing_limits = {
            provider: budget.limit
            for provider, budget in existing.budgets.items()
        }
        if existing_limits != normalized_budgets:
            raise WorkerError("worker run already exists with different budgets")
        return existing
    prefix = _run_prefix(run_id)
    stray = conn.execute(
        "SELECT 1 FROM schema_meta WHERE substr(key,1,?) = ? LIMIT 1",
        (len(prefix), prefix),
    ).fetchone()
    if stray is not None:
        raise WorkerStateError("worker run has stray state without metadata")
    now = clock()
    items = _work_items_from_target_set(target_set, run_id, now)
    budgets_state = {
        provider: WorkerBudgetState(
            provider=provider,
            limit=normalized_budgets[provider],
            used=0,
            updated_at_ms=now,
        )
        for provider in KNOWN_PROVIDERS
    }
    state = WorkerRunState(
        run_id=run_id,
        target_mode=target_set.mode,
        target_count=len(target_set.targets),
        work_count=len(items),
        lease_ms=lease,
        retry_delay_ms=retry,
        budget_retry_ms=budget_retry,
        created_at_ms=now,
        updated_at_ms=now,
        next_lease_token=0,
        budgets=budgets_state,
        items=tuple(items),
        target_set=target_set,
        previous_run_id=None,
        earliest_retry_at_ms=None,
    )
    _write_targets_snapshot(conn, run_id, target_set)
    _write_meta(conn, state)
    for provider in sorted(KNOWN_PROVIDERS):
        _write_budget_for_run(conn, run_id, budgets_state[provider])
    for item in items:
        _write_work(conn, item)
    return state


def initialize_worker_run(
    conn: sqlite3.Connection,
    *,
    run_id: str = "default",
    now_ms: int | None = None,
    clock_ms: Callable[[], int] | None = None,
    lease_ms: int = DEFAULT_LEASE_MS,
    retry_delay_ms: int = DEFAULT_RETRY_DELAY_MS,
    budget_retry_ms: int = DEFAULT_BUDGET_RETRY_MS,
    budgets: Mapping[str, int] | None = None,
) -> WorkerRunState:
    """Create or load one durable worker run over the persisted target set."""
    run_id = _validate_run_id(run_id)
    lease = _validate_delay_ms(lease_ms, "lease_ms")
    retry = _validate_delay_ms(retry_delay_ms, "retry_delay_ms")
    budget_retry = _validate_delay_ms(budget_retry_ms, "budget_retry_ms")
    normalized_budgets = _normalize_budgets(budgets)
    clock = _resolve_clock(now_ms=now_ms, clock_ms=clock_ms)
    with _write_scope(conn):
        target_set = load_target_set(conn)
        if target_set is None:
            raise WorkerError("persisted target set is required")
        if len(target_set.targets) > MAX_TARGET_SET_SIZE:
            raise WorkerError("persisted target set exceeds worker limit")
        return _initialize_worker_run_locked(
            conn,
            target_set,
            run_id=run_id,
            lease=lease,
            retry=retry,
            budget_retry=budget_retry,
            normalized_budgets=normalized_budgets,
            clock=clock,
        )


def initialize_worker_run_from_target_set(
    conn: sqlite3.Connection,
    target_set: TargetSet,
    *,
    run_id: str = "default",
    now_ms: int | None = None,
    clock_ms: Callable[[], int] | None = None,
    lease_ms: int = DEFAULT_LEASE_MS,
    retry_delay_ms: int = DEFAULT_RETRY_DELAY_MS,
    budget_retry_ms: int = DEFAULT_BUDGET_RETRY_MS,
    budgets: Mapping[str, int] | None = None,
) -> WorkerRunState:
    """Initialize a run from an already captured target set without global reread."""
    run_id = _validate_run_id(run_id)
    lease = _validate_delay_ms(lease_ms, "lease_ms")
    retry = _validate_delay_ms(retry_delay_ms, "retry_delay_ms")
    budget_retry = _validate_delay_ms(budget_retry_ms, "budget_retry_ms")
    normalized_budgets = _normalize_budgets(budgets)
    clock = _resolve_clock(now_ms=now_ms, clock_ms=clock_ms)
    try:
        validated = deserialize_target_set(serialize_target_set(target_set))
    except TargetSetError as exc:
        raise WorkerError(str(exc)) from exc
    if len(validated.targets) > MAX_TARGET_SET_SIZE:
        raise WorkerError("captured target set exceeds worker limit")
    with _write_scope(conn):
        return _initialize_worker_run_locked(
            conn,
            validated,
            run_id=run_id,
            lease=lease,
            retry=retry,
            budget_retry=budget_retry,
            normalized_budgets=normalized_budgets,
            clock=clock,
        )


def apply_run_budget_caps(
    conn: sqlite3.Connection,
    run_id: str,
    pass_remaining: Mapping[str, int],
    *,
    now_ms: int,
) -> dict[str, int]:
    """Temporarily cap one run's remaining provider budgets within an active transaction."""
    from quality.worker_state import _load_run_state, _write_budget_for_run

    with _write_scope(conn):
        state = _load_run_state(conn, run_id)
        originals: dict[str, int] = {}
        for provider, cap in pass_remaining.items():
            if provider not in state.budgets:
                continue
            budget = state.budgets[provider]
            originals[provider] = int(budget.limit)
            remaining_run = max(0, int(budget.limit) - int(budget.used))
            allowed = min(remaining_run, max(0, int(cap)))
            capped_limit = min(int(budget.limit), int(budget.used) + allowed)
            if capped_limit != int(budget.limit):
                _write_budget_for_run(
                    conn,
                    run_id,
                    replace(budget, limit=capped_limit, updated_at_ms=int(now_ms)),
                )
        return originals


def restore_run_budget_limits(
    conn: sqlite3.Connection,
    run_id: str,
    originals: Mapping[str, int],
    *,
    now_ms: int,
) -> None:
    """Restore original per-run provider limits after a pass-budget execution."""
    from quality.worker_state import _load_run_state, _write_budget_for_run

    with _write_scope(conn):
        state = _load_run_state(conn, run_id)
        for provider, original_limit in originals.items():
            if provider not in state.budgets:
                continue
            budget = state.budgets[provider]
            target_limit = max(int(original_limit), int(budget.used))
            if target_limit != int(budget.limit):
                _write_budget_for_run(
                    conn,
                    run_id,
                    replace(budget, limit=target_limit, updated_at_ms=int(now_ms)),
                )
