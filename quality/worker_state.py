"""Resumable per-source quality worker persisted in v5 schema_meta rows."""

from __future__ import annotations

import os
import re
import sqlite3
import time
import uuid
from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Iterator, Mapping

from quality.eligibility import DEFAULT_FRESHNESS_POLICY, FreshnessPolicy
from quality.models import (
    ARXIV_SOURCE,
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
    SQLITE_MAX_INT,
)
from quality.outcomes import (
    canonical_repository_from_identity,
    parse_provider_arxiv_id,
)
from quality.storage import (
    find_open_repository_declarations,
    provider_wait_until,
    record_provider_failure,
)
from quality.worker_sender import defer_sigalrm as _defer_sigalrm
from quality.targets import (
    MAX_TARGET_SET_SIZE,
    TARGET_JOB_CITATION,
    TARGET_JOB_VERSION,
    TARGET_OUTCOMES,
    TARGET_REASONS,
    TargetSet,
    TargetSetError,
    deserialize_target_set,
    load_target_set,
    serialize_target_set,
)
from storage.config import get_store_dir
from storage.db import read_tx, write_tx
from storage.schema import dumps_json_strict, parse_json_strict

WORKER_NAMESPACE = "quality_worker_v1"
WORKER_FORMAT_VERSION = 1
MAX_WORK_ITEMS = MAX_TARGET_SET_SIZE * 3
DEFAULT_LEASE_MS = 30_000
DEFAULT_RETRY_DELAY_MS = 60_000
DEFAULT_BUDGET_RETRY_MS = 60_000
MAX_WORKER_DELAY_MS = 24 * 60 * 60 * 1000
MAX_PROVIDER_BUDGET = 1_000_000

DEFAULT_PROVIDER_BUDGETS: dict[str, int] = {
    SEMANTIC_SCHOLAR_SOURCE: 100,
    ARXIV_SOURCE: 100,
    GITHUB_SOURCE: 100,
}

SOURCE_CITATION = "citation"
SOURCE_ARXIV = "arxiv"
SOURCE_REPOSITORY = "repository"
WORK_SOURCES = frozenset({SOURCE_CITATION, SOURCE_ARXIV, SOURCE_REPOSITORY})
SOURCE_PROVIDER: dict[str, str] = {
    SOURCE_CITATION: SEMANTIC_SCHOLAR_SOURCE,
    SOURCE_ARXIV: ARXIV_SOURCE,
    SOURCE_REPOSITORY: GITHUB_SOURCE,
}
SOURCE_ORDER: dict[str, int] = {
    SOURCE_CITATION: 0,
    SOURCE_ARXIV: 1,
    SOURCE_REPOSITORY: 2,
}

WORK_STATUS_PENDING = "pending"
WORK_STATUS_LEASED = "leased"
WORK_STATUS_RETRY_WAIT = "retry_wait"
WORK_STATUS_TERMINAL = "terminal"
WORK_STATUSES = frozenset(
    {
        WORK_STATUS_PENDING,
        WORK_STATUS_LEASED,
        WORK_STATUS_RETRY_WAIT,
        WORK_STATUS_TERMINAL,
    }
)

WORK_OUTCOME_ACCEPTED = "accepted"
WORK_OUTCOME_TERMINAL = "terminal"
WORK_OUTCOME_NO_RECORD = "no_record"
WORK_OUTCOME_RETRYABLE = "retryable"
WORK_OUTCOME_PROVIDER_PAUSED = "provider_paused"
WORK_OUTCOME_BUDGET_STOPPED = "budget_stopped"
WORK_OUTCOME_SUBJECT_MISSING = "subject_missing"
WORK_OUTCOME_DECLARATION_MISSING = "declaration_missing"
WORK_OUTCOME_FAILED = "failed"
WORK_OUTCOME_FRESH = "fresh"
WORK_OUTCOMES = frozenset(
    {
        WORK_OUTCOME_ACCEPTED,
        WORK_OUTCOME_FRESH,
        WORK_OUTCOME_TERMINAL,
        WORK_OUTCOME_NO_RECORD,
        WORK_OUTCOME_RETRYABLE,
        WORK_OUTCOME_PROVIDER_PAUSED,
        WORK_OUTCOME_BUDGET_STOPPED,
        WORK_OUTCOME_SUBJECT_MISSING,
        WORK_OUTCOME_DECLARATION_MISSING,
        WORK_OUTCOME_FAILED,
    }
)
TERMINAL_WORK_OUTCOMES = frozenset(
    {
        WORK_OUTCOME_ACCEPTED,
        WORK_OUTCOME_FRESH,
        WORK_OUTCOME_TERMINAL,
        WORK_OUTCOME_NO_RECORD,
        WORK_OUTCOME_SUBJECT_MISSING,
        WORK_OUTCOME_DECLARATION_MISSING,
    }
)
RETRY_WORK_OUTCOMES = frozenset(
    {
        WORK_OUTCOME_RETRYABLE,
        WORK_OUTCOME_PROVIDER_PAUSED,
        WORK_OUTCOME_BUDGET_STOPPED,
        WORK_OUTCOME_FAILED,
    }
)
PROVIDER_FAILURE_OUTCOMES = frozenset(
    {
        PROVIDER_AUTH_FAILURE,
        PROVIDER_RATE_LIMITED,
        PROVIDER_TIMEOUT,
        PROVIDER_NETWORK_ERROR,
        PROVIDER_SERVER_ERROR,
        PROVIDER_MALFORMED,
        PROVIDER_PROTOCOL_ERROR,
    }
)

_RUN_ID_RE = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
_ERROR_CLASS_RE = re.compile(r"\A[a-z][a-z0-9_]{0,63}\Z")

_META_FIELDS = frozenset(
    {
        "format_version",
        "run_id",
        "target_mode",
        "target_count",
        "work_count",
        "lease_ms",
        "retry_delay_ms",
        "budget_retry_ms",
        "created_at_ms",
        "updated_at_ms",
        "next_lease_token",
        "previous_run_id",
        "earliest_retry_at_ms",
        "retired",
        "successor_run_id",
    }
)
_BUDGET_FIELDS = frozenset(
    {
        "format_version",
        "provider",
        "limit",
        "used",
        "updated_at_ms",
    }
)
_WORK_FIELDS = frozenset(
    {
        "format_version",
        "work_id",
        "run_id",
        "position",
        "target_position",
        "source",
        "provider",
        "arxiv_id",
        "target_version",
        "target_outcome",
        "target_reason",
        "requested_version",
        "displayed_version",
        "arxiv_version",
        "paper_scoped",
        "version_scoped",
        "depends_on",
        "status",
        "last_outcome",
        "attempt_count",
        "lease_owner",
        "lease_token",
        "lease_expires_at_ms",
        "next_retry_at",
        "bindings",
        "completed_bindings",
        "send_tokens",
        "send_grants",
        "last_attempt_at_ms",
        "completed_at_ms",
        "error_class",
        "created_at_ms",
        "updated_at_ms",
    }
)


class WorkerError(ValueError):
    """Raised for invalid worker requests or operations."""


class WorkerStateError(WorkerError):
    """Raised when persisted worker state is missing or corrupt."""


@dataclass(frozen=True)
class WorkerBudgetState:
    provider: str
    limit: int
    used: int
    updated_at_ms: int

    @property
    def remaining(self) -> int:
        return max(0, int(self.limit) - int(self.used))


@dataclass(frozen=True)
class WorkerSendGrant:
    token: int
    lease_token: int
    provider: str
    arxiv_id: str
    version: int | None
    association_id: int | None
    repo_key: str | None
    admitted_at_ms: int
    lease_expires_at_ms: int
    dispatched_at_ms: int | None = None
    started_at_ms: int | None = None

    @property
    def dispatched(self) -> bool:
        return self.dispatched_at_ms is not None

    @property
    def started(self) -> bool:
        return self.started_at_ms is not None


@dataclass(frozen=True)
class WorkerWorkItem:
    work_id: str
    run_id: str
    position: int
    target_position: int
    source: str
    provider: str
    arxiv_id: str
    target_version: int | None
    target_outcome: str
    target_reason: str
    requested_version: int | None
    displayed_version: int | None
    arxiv_version: int | None
    paper_scoped: bool
    version_scoped: bool
    depends_on: str | None
    status: str
    last_outcome: str | None
    attempt_count: int
    lease_owner: str | None
    lease_token: int | None
    lease_expires_at_ms: int | None
    next_retry_at: int | None
    bindings: tuple[tuple[int, str], ...]
    completed_bindings: tuple[tuple[int, str], ...]
    send_tokens: tuple[int, ...]
    send_grants: tuple[WorkerSendGrant, ...]
    last_attempt_at_ms: int | None
    completed_at_ms: int | None
    error_class: str | None
    created_at_ms: int
    updated_at_ms: int


@dataclass(frozen=True)
class WorkerRunState:
    run_id: str
    target_mode: str
    target_count: int
    work_count: int
    lease_ms: int
    retry_delay_ms: int
    budget_retry_ms: int
    created_at_ms: int
    updated_at_ms: int
    next_lease_token: int
    budgets: dict[str, WorkerBudgetState]
    items: tuple[WorkerWorkItem, ...]
    target_set: TargetSet
    previous_run_id: str | None = None
    earliest_retry_at_ms: int | None = None
    retired: bool = False
    successor_run_id: str | None = None

    def status_counts(self) -> dict[str, int]:
        counts = Counter(item.status for item in self.items)
        return {status: counts.get(status, 0) for status in sorted(WORK_STATUSES)}

    def outcome_counts(self) -> dict[str, int]:
        counts = Counter(
            item.last_outcome
            for item in self.items
            if item.last_outcome is not None
        )
        return {
            outcome: counts.get(outcome, 0)
            for outcome in sorted(WORK_OUTCOMES)
            if counts.get(outcome, 0)
        }

    def target_counts(self) -> dict[str, int]:
        counts = Counter(target.outcome for target in self.target_set.targets)
        return dict(sorted(counts.items()))

    def source_counts(self) -> dict[str, dict[str, Any]]:
        result: dict[str, dict[str, Any]] = {}
        for source in sorted(WORK_SOURCES):
            subset = [item for item in self.items if item.source == source]
            status_counts = Counter(item.status for item in subset)
            outcome_counts = Counter(
                item.last_outcome
                for item in subset
                if item.last_outcome is not None
            )
            result[source] = {
                "total": len(subset),
                "statuses": {
                    status: status_counts.get(status, 0)
                    for status in sorted(WORK_STATUSES)
                },
                "outcomes": {
                    outcome: outcome_counts.get(outcome, 0)
                    for outcome in sorted(WORK_OUTCOMES)
                    if outcome_counts.get(outcome, 0)
                },
            }
        return result


@dataclass(frozen=True)
class WorkerSettlement:
    fetch_token: int
    received_at_ms: int
    outcome: str
    citation_count: int | None = None
    returned_arxiv_id: str | None = None
    returned_version: int | None = None
    returned_repo: str | None = None
    comments: str | None = None
    journal_ref: str | None = None
    doi: str | None = None
    summary: str | None = None
    title: str | None = None
    source_version: str | None = None
    archived: bool | None = None
    stars: int | None = None
    forks: int | None = None
    pushed_at: str | None = None
    canonical_url: str | None = None
    error_class: str | None = None
    next_retry_at: int | None = None
    no_record_until: int | None = None
    retry_after_ms: int | None = None


@dataclass(frozen=True)
class WorkerFetchResult:
    outcome: str
    commit: Callable[[sqlite3.Connection], Any] | None = field(
        default=None, repr=False, compare=False
    )
    settlements: tuple[WorkerSettlement, ...] = ()
    provider_outcome: str | None = None
    retry_after_ms: int | None = None
    next_retry_at: int | None = None
    error_class: str | None = None
    fetch_token: int | None = None
    received_at_ms: int | None = None
    completed_bindings: tuple[tuple[int, str], ...] | None = None


@dataclass(frozen=True)
class WorkerContext:
    run_id: str
    owner_id: str
    lease_token: int
    now_ms: int
    store_dir: str
    item: WorkerWorkItem
    _conn: sqlite3.Connection = field(repr=False, compare=False)
    _clock: Callable[[], int] = field(repr=False, compare=False)
    _policy: FreshnessPolicy = field(
        repr=False, compare=False, default=DEFAULT_FRESHNESS_POLICY
    )
    _lease_deadline_mono: float | None = field(
        repr=False, compare=False, default=None
    )
    _send_state: dict[str, Any] = field(
        default_factory=dict, repr=False, compare=False
    )

    @property
    def fetch_token(self) -> int | None:
        value = self._send_state.get("fetch_token")
        return int(value) if value is not None else None

    @property
    def last_fetch_token(self) -> int | None:
        return self.fetch_token

    @property
    def admitted_at_ms(self) -> int | None:
        value = self._send_state.get("admitted_at_ms")
        return int(value) if value is not None else None

    @property
    def send_tokens(self) -> tuple[int, ...]:
        return tuple(int(t) for t in self._send_state.get("send_tokens", ()))

    @property
    def grants(self) -> tuple[WorkerSendGrant, ...]:
        return tuple(self._send_state.get("grants", ()))

    @property
    def current_grant(self) -> WorkerSendGrant | None:
        grants = self.grants
        return grants[-1] if grants else None

    def current_time_ms(self) -> int:
        return int(self._clock())

    def _operation_deadline_mono(
        self, operation_deadline_mono: float | None
    ) -> float:
        import time

        current_mono = time.monotonic()
        if self._lease_deadline_mono is not None:
            deadline = self._lease_deadline_mono
            if deadline <= current_mono:
                return current_mono
        else:
            now_clock = int(self._clock())
            lease_deadline = self.item.lease_expires_at_ms
            if lease_deadline is None:
                lease_deadline = now_clock
            remaining_ms = int(lease_deadline) - now_clock
            if remaining_ms <= 0:
                return current_mono
            deadline = current_mono + remaining_ms / 1000.0
        if operation_deadline_mono is not None:
            if isinstance(operation_deadline_mono, bool):
                return time.monotonic()
            try:
                requested = float(operation_deadline_mono)
            except (TypeError, ValueError):
                return time.monotonic()
            if requested != requested or requested <= 0:
                return time.monotonic()
            deadline = min(deadline, requested)
        return deadline

    @property
    def dispatch_deadline_mono(self) -> float:
        return self._operation_deadline_mono(None)

    def remaining_dispatch_ms(self) -> int:
        import time

        remaining = self.dispatch_deadline_mono - time.monotonic()
        return max(0, int(remaining * 1000.0))

    def consume_send(
        self,
        provider: str | None = None,
        *,
        binding: tuple[int, str] | list[Any] | None = None,
        association_id: int | None = None,
        repo_key: str | None = None,
        operation_deadline_mono: float | None = None,
    ) -> bool:
        from quality.worker import (
            _consume_worker_send,
            _dispatch_grant_allowed,
            _mark_worker_send_dispatched,
            _mark_worker_send_started,
            _revoke_worker_send,
        )

        chosen = self.item.provider if provider is None else provider
        requested_binding: tuple[int, str] | None = None
        if binding is not None:
            if (
                not isinstance(binding, (tuple, list))
                or len(binding) != 2
                or isinstance(binding[0], bool)
                or not isinstance(binding[0], int)
                or not isinstance(binding[1], str)
            ):
                raise WorkerError("binding must be an (association_id, repo_key) pair")
            requested_binding = (int(binding[0]), str(binding[1]))
        elif association_id is not None or repo_key is not None:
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
            requested_binding = (int(association_id), str(repo_key))
        with _defer_sigalrm():
            deadline_mono = self._operation_deadline_mono(operation_deadline_mono)
            grant = _consume_worker_send(
                self._conn,
                run_id=self.run_id,
                work_id=self.item.work_id,
                owner_id=self.owner_id,
                lease_token=self.lease_token,
                provider=chosen,
                clock=self._clock,
                lease_expires_at_ms=self.item.lease_expires_at_ms,
                policy=self._policy,
                requested_binding=requested_binding,
                deadline_mono=deadline_mono,
            )
            if grant is None:
                return False
            post_ms = int(self._clock())
            if post_ms >= int(grant.lease_expires_at_ms) or time.monotonic() >= deadline_mono:
                _revoke_worker_send(
                    self._conn,
                    run_id=self.run_id,
                    work_id=self.item.work_id,
                    owner_id=self.owner_id,
                    lease_token=self.lease_token,
                    token=grant.token,
                    now_ms=post_ms,
                )
                return False
            dispatched = _mark_worker_send_dispatched(
                self._conn,
                run_id=self.run_id,
                work_id=self.item.work_id,
                owner_id=self.owner_id,
                lease_token=self.lease_token,
                token=grant.token,
                provider=chosen,
                clock=self._clock,
                lease_expires_at_ms=grant.lease_expires_at_ms,
                policy=self._policy,
                deadline_mono=deadline_mono,
            )
            if dispatched is None:
                _revoke_worker_send(
                    self._conn,
                    run_id=self.run_id,
                    work_id=self.item.work_id,
                    owner_id=self.owner_id,
                    lease_token=self.lease_token,
                    token=grant.token,
                    now_ms=int(self._clock()),
                )
                return False
            post_ms = int(self._clock())
            if post_ms >= int(dispatched.lease_expires_at_ms) or time.monotonic() >= deadline_mono:
                _revoke_worker_send(
                    self._conn,
                    run_id=self.run_id,
                    work_id=self.item.work_id,
                    owner_id=self.owner_id,
                    lease_token=self.lease_token,
                    token=dispatched.token,
                    now_ms=post_ms,
                )
                return False
            if not _dispatch_grant_allowed(
                self._conn,
                run_id=self.run_id,
                work_id=self.item.work_id,
                owner_id=self.owner_id,
                lease_token=self.lease_token,
                provider=chosen,
                grant=dispatched,
                now_ms=post_ms,
                policy=self._policy,
            ):
                _revoke_worker_send(
                    self._conn,
                    run_id=self.run_id,
                    work_id=self.item.work_id,
                    owner_id=self.owner_id,
                    lease_token=self.lease_token,
                    token=dispatched.token,
                    now_ms=post_ms,
                )
                return False
            started = _mark_worker_send_started(
                self._conn,
                run_id=self.run_id,
                work_id=self.item.work_id,
                owner_id=self.owner_id,
                lease_token=self.lease_token,
                token=dispatched.token,
                provider=chosen,
                clock=self._clock,
                lease_expires_at_ms=dispatched.lease_expires_at_ms,
                policy=self._policy,
                deadline_mono=deadline_mono,
            )
            if started is None:
                _revoke_worker_send(
                    self._conn,
                    run_id=self.run_id,
                    work_id=self.item.work_id,
                    owner_id=self.owner_id,
                    lease_token=self.lease_token,
                    token=dispatched.token,
                    now_ms=int(self._clock()),
                )
                return False
            final_ms = int(self._clock())
            final_allowed = (
                final_ms < int(started.lease_expires_at_ms)
                and time.monotonic() < deadline_mono
                and _dispatch_grant_allowed(
                    self._conn,
                    run_id=self.run_id,
                    work_id=self.item.work_id,
                    owner_id=self.owner_id,
                    lease_token=self.lease_token,
                    provider=chosen,
                    grant=started,
                    now_ms=final_ms,
                    policy=self._policy,
                )
            )
            # Sample both clocks again after the final persisted admission read:
            # a delayed SQLite/state check may consume the remaining lease.
            after_ms = int(self._clock())
            if (
                not final_allowed
                or after_ms >= int(started.lease_expires_at_ms)
                or time.monotonic() >= deadline_mono
            ):
                # The request was never handed to the handler; refund its reservation.
                _revoke_worker_send(
                    self._conn,
                    run_id=self.run_id,
                    work_id=self.item.work_id,
                    owner_id=self.owner_id,
                    lease_token=self.lease_token,
                    token=started.token,
                    now_ms=after_ms,
                    allow_started=True,
                )
                return False
            self._send_state["fetch_token"] = int(started.token)
            self._send_state["admitted_at_ms"] = int(started.admitted_at_ms)
            self._send_state.setdefault("send_tokens", []).append(int(started.token))
            self._send_state.setdefault("grants", []).append(started)
            return True

    def run_sender(
        self,
        sender: Callable[[], Any],
        provider: str | None = None,
        *,
        binding: tuple[int, str] | list[Any] | None = None,
        association_id: int | None = None,
        repo_key: str | None = None,
        operation_deadline_mono: float | None = None,
    ) -> Any:
        """Admit one send, then run a transport-like sender in a reaped child."""
        from quality.worker_sender import supervised_context_sender

        return supervised_context_sender(
            self,
            sender,
            provider,
            binding=binding,
            association_id=association_id,
            repo_key=repo_key,
            operation_deadline_mono=operation_deadline_mono,
        )

@dataclass(frozen=True)
class WorkerRunResult:
    run_id: str
    owner_id: str
    claimed_count: int
    settled_count: int
    discarded_count: int
    state: WorkerRunState


class _SettlementCommitFailed(Exception):
    def __init__(self, error_class: str = "commit_failed") -> None:
        super().__init__(error_class)
        self.error_class = error_class


WorkerSourceHandler = Callable[[WorkerContext], WorkerFetchResult]


def _validate_int(
    value: Any,
    name: str,
    *,
    minimum: int = 0,
    maximum: int = SQLITE_MAX_INT,
) -> int:
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or value < minimum
        or value > maximum
    ):
        raise WorkerError(f"{name} must be an integer in {minimum}..{maximum}")
    return int(value)


def _validate_run_id(run_id: Any) -> str:
    if not isinstance(run_id, str) or _RUN_ID_RE.fullmatch(run_id) is None:
        raise WorkerError("run_id must match [A-Za-z0-9][A-Za-z0-9._-]{0,127}")
    return run_id


def _validate_owner_id(owner_id: Any) -> str:
    if (
        not isinstance(owner_id, str)
        or not owner_id.strip()
        or len(owner_id) > 128
        or any(ord(ch) < 0x20 for ch in owner_id)
    ):
        raise WorkerError("owner_id must be a non-empty bounded string")
    return owner_id


def _validate_delay_ms(value: Any, name: str) -> int:
    return _validate_int(value, name, minimum=1, maximum=MAX_WORKER_DELAY_MS)


def _epoch_ms() -> int:
    return int(time.time() * 1000)


def _resolve_clock(
    *,
    now_ms: int | None,
    clock_ms: Callable[[], int] | None,
) -> Callable[[], int]:
    if now_ms is not None and clock_ms is not None:
        raise WorkerError("provide now_ms or clock_ms, not both")
    if clock_ms is not None:
        if not callable(clock_ms):
            raise WorkerError("clock_ms must be callable")

        def _clock() -> int:
            return _validate_int(clock_ms(), "clock_ms", minimum=0)

        return _clock
    if now_ms is not None:
        fixed = _validate_int(now_ms, "now_ms", minimum=0)
        return lambda: fixed

    def _wall_clock() -> int:
        return _validate_int(_epoch_ms(), "clock_ms", minimum=0)

    return _wall_clock


def _normalize_budgets(
    budgets: Mapping[str, int] | None,
) -> dict[str, int]:
    normalized = dict(DEFAULT_PROVIDER_BUDGETS)
    if budgets is None:
        return normalized
    if not isinstance(budgets, Mapping):
        raise WorkerError("budgets must be a mapping of provider to limit")
    for provider, raw_limit in budgets.items():
        if provider not in KNOWN_PROVIDERS:
            raise WorkerError(f"unknown provider budget: {provider!r}")
        normalized[provider] = _validate_int(
            raw_limit,
            f"budget[{provider}]",
            minimum=0,
            maximum=MAX_PROVIDER_BUDGET,
        )
    return normalized


def _run_prefix(run_id: str) -> str:
    return f"{WORKER_NAMESPACE}:run:{run_id}:"


def _meta_key(run_id: str) -> str:
    return _run_prefix(run_id) + "meta"


def _budget_key(run_id: str, provider: str) -> str:
    return _run_prefix(run_id) + f"budget:{provider}"


def _work_key(run_id: str, position: int) -> str:
    return _run_prefix(run_id) + f"work:{position:06d}"


def _targets_key(run_id: str) -> str:
    return _run_prefix(run_id) + "targets"


def _write_targets_snapshot(
    conn: sqlite3.Connection, run_id: str, target_set: TargetSet
) -> None:
    conn.execute(
        """INSERT INTO schema_meta(key, value) VALUES (?, ?)
           ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
        (
            _targets_key(run_id),
            dumps_json_strict(serialize_target_set(target_set)),
        ),
    )


def _work_id_for(target_position: int, source: str) -> str:
    return f"{target_position}:{source}"


@contextmanager
def _read_snapshot(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    if conn.in_transaction:
        yield conn
        return
    with read_tx(conn):
        yield conn


def _budget_to_dict(budget: WorkerBudgetState) -> dict[str, Any]:
    return {
        "format_version": WORKER_FORMAT_VERSION,
        "provider": budget.provider,
        "limit": budget.limit,
        "used": budget.used,
        "updated_at_ms": budget.updated_at_ms,
    }


def _work_to_dict(item: WorkerWorkItem) -> dict[str, Any]:
    return {
        "format_version": WORKER_FORMAT_VERSION,
        "work_id": item.work_id,
        "run_id": item.run_id,
        "position": item.position,
        "target_position": item.target_position,
        "source": item.source,
        "provider": item.provider,
        "arxiv_id": item.arxiv_id,
        "target_version": item.target_version,
        "target_outcome": item.target_outcome,
        "target_reason": item.target_reason,
        "requested_version": item.requested_version,
        "displayed_version": item.displayed_version,
        "arxiv_version": item.arxiv_version,
        "paper_scoped": item.paper_scoped,
        "version_scoped": item.version_scoped,
        "depends_on": item.depends_on,
        "status": item.status,
        "last_outcome": item.last_outcome,
        "attempt_count": item.attempt_count,
        "lease_owner": item.lease_owner,
        "lease_token": item.lease_token,
        "lease_expires_at_ms": item.lease_expires_at_ms,
        "next_retry_at": item.next_retry_at,
        "bindings": [[assoc, repo] for assoc, repo in item.bindings],
        "completed_bindings": [
            [assoc, repo] for assoc, repo in item.completed_bindings
        ],
        "send_tokens": list(item.send_tokens),
        "send_grants": [
            {
                "token": grant.token,
                "lease_token": grant.lease_token,
                "provider": grant.provider,
                "arxiv_id": grant.arxiv_id,
                "version": grant.version,
                "association_id": grant.association_id,
                "repo_key": grant.repo_key,
                "admitted_at_ms": grant.admitted_at_ms,
                "lease_expires_at_ms": grant.lease_expires_at_ms,
                "dispatched_at_ms": grant.dispatched_at_ms,
                "started_at_ms": grant.started_at_ms,
            }
            for grant in item.send_grants
        ],
        "last_attempt_at_ms": item.last_attempt_at_ms,
        "completed_at_ms": item.completed_at_ms,
        "error_class": item.error_class,
        "created_at_ms": item.created_at_ms,
        "updated_at_ms": item.updated_at_ms,
    }


def _earliest_retry_at_ms(items: tuple[WorkerWorkItem, ...]) -> int | None:
    retry_times = [
        int(item.next_retry_at)
        for item in items
        if item.status != WORK_STATUS_TERMINAL
        and item.next_retry_at is not None
    ]
    return min(retry_times) if retry_times else None


def _meta_to_dict(state: WorkerRunState) -> dict[str, Any]:
    return {
        "format_version": WORKER_FORMAT_VERSION,
        "run_id": state.run_id,
        "target_mode": state.target_mode,
        "target_count": state.target_count,
        "work_count": state.work_count,
        "lease_ms": state.lease_ms,
        "retry_delay_ms": state.retry_delay_ms,
        "budget_retry_ms": state.budget_retry_ms,
        "created_at_ms": state.created_at_ms,
        "updated_at_ms": state.updated_at_ms,
        "next_lease_token": state.next_lease_token,
        "previous_run_id": state.previous_run_id,
        "earliest_retry_at_ms": _earliest_retry_at_ms(state.items),
        "retired": bool(state.retired),
        "successor_run_id": state.successor_run_id,
    }


def _write_meta(conn: sqlite3.Connection, state: WorkerRunState) -> None:
    conn.execute(
        """INSERT INTO schema_meta(key, value) VALUES (?, ?)
           ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
        (_meta_key(state.run_id), dumps_json_strict(_meta_to_dict(state))),
    )


def _write_budget_for_run(
    conn: sqlite3.Connection, run_id: str, budget: WorkerBudgetState
) -> None:
    conn.execute(
        """INSERT INTO schema_meta(key, value) VALUES (?, ?)
           ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
        (
            _budget_key(run_id, budget.provider),
            dumps_json_strict(_budget_to_dict(budget)),
        ),
    )


def _write_work(conn: sqlite3.Connection, item: WorkerWorkItem) -> None:
    conn.execute(
        """INSERT INTO schema_meta(key, value) VALUES (?, ?)
           ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
        (
            _work_key(item.run_id, item.position),
            dumps_json_strict(_work_to_dict(item)),
        ),
    )


def _parse_work(
    raw: Any,
    *,
    run_id: str,
    expected_position: int,
    work_count: int,
    target_count: int,
) -> WorkerWorkItem:
    if not isinstance(raw, Mapping) or set(raw.keys()) != _WORK_FIELDS:
        raise WorkerStateError("corrupt worker work row shape")
    if (
        isinstance(raw["format_version"], bool)
        or raw["format_version"] != WORKER_FORMAT_VERSION
    ):
        raise WorkerStateError("unsupported worker work row version")
    if raw["run_id"] != run_id:
        raise WorkerStateError("worker work row run mismatch")
    position = _validate_int(raw["position"], "work position", maximum=MAX_WORK_ITEMS)
    if position != expected_position or position >= work_count:
        raise WorkerStateError("corrupt worker work position")
    target_position = _validate_int(
        raw["target_position"],
        "target_position",
        maximum=MAX_TARGET_SET_SIZE,
    )
    if target_position >= target_count:
        raise WorkerStateError("worker work target_position out of range")
    source = raw["source"]
    if not isinstance(source, str) or source not in WORK_SOURCES:
        raise WorkerStateError("corrupt worker source")
    provider = raw["provider"]
    if provider != SOURCE_PROVIDER[source]:
        raise WorkerStateError("corrupt worker provider")
    work_id = raw["work_id"]
    if work_id != _work_id_for(target_position, source):
        raise WorkerStateError("corrupt worker work_id")
    arxiv_id = raw["arxiv_id"]
    parsed_arxiv = parse_provider_arxiv_id(arxiv_id)
    if parsed_arxiv is None or parsed_arxiv[2]:
        raise WorkerStateError("corrupt worker arxiv_id")
    target_outcome = raw["target_outcome"]
    target_reason = raw["target_reason"]
    if not isinstance(target_outcome, str) or target_outcome not in TARGET_OUTCOMES:
        raise WorkerStateError("corrupt worker target_outcome")
    if not isinstance(target_reason, str) or target_reason not in TARGET_REASONS:
        raise WorkerStateError("corrupt worker target_reason")

    def optional_version(value: Any, minimum: int) -> int | None:
        if value is None:
            return None
        return _validate_int(value, "worker version", minimum=minimum)

    requested_version = optional_version(raw["requested_version"], 0)
    displayed_version = optional_version(raw["displayed_version"], 0)
    arxiv_version = optional_version(raw["arxiv_version"], 1)
    target_version = optional_version(raw["target_version"], 1)
    if source == SOURCE_CITATION:
        if target_version is not None:
            raise WorkerStateError("citation work cannot have target_version")
    else:
        if target_version is None or arxiv_version != target_version:
            raise WorkerStateError("version work target_version mismatch")
    paper_scoped = raw["paper_scoped"]
    version_scoped = raw["version_scoped"]
    if not isinstance(paper_scoped, bool) or not isinstance(version_scoped, bool):
        raise WorkerStateError("corrupt worker scope flags")
    if not paper_scoped:
        raise WorkerStateError("worker work must be paper-scoped")
    if source != SOURCE_CITATION and not version_scoped:
        raise WorkerStateError("version work must be version-scoped")
    depends_on = raw["depends_on"]
    if source == SOURCE_REPOSITORY:
        expected_dep = _work_id_for(target_position, SOURCE_ARXIV)
        if depends_on != expected_dep:
            raise WorkerStateError("corrupt repository dependency")
    elif depends_on is not None:
        raise WorkerStateError("corrupt worker dependency")
    status = raw["status"]
    if not isinstance(status, str) or status not in WORK_STATUSES:
        raise WorkerStateError("corrupt worker status")
    last_outcome = raw["last_outcome"]
    if last_outcome is not None and (
        not isinstance(last_outcome, str) or last_outcome not in WORK_OUTCOMES
    ):
        raise WorkerStateError("corrupt worker last_outcome")
    attempt_count = _validate_int(
        raw["attempt_count"], "attempt_count", maximum=SQLITE_MAX_INT
    )
    lease_owner = raw["lease_owner"]
    lease_token = raw["lease_token"]
    lease_expires_at_ms = raw["lease_expires_at_ms"]
    next_retry_at = raw["next_retry_at"]
    last_attempt_at_ms = raw["last_attempt_at_ms"]
    completed_at_ms = raw["completed_at_ms"]
    if lease_owner is not None:
        lease_owner = _validate_owner_id(lease_owner)
    if lease_token is not None:
        lease_token = _validate_int(lease_token, "lease_token", minimum=1)
    for name, value in (
        ("lease_expires_at_ms", lease_expires_at_ms),
        ("next_retry_at", next_retry_at),
        ("last_attempt_at_ms", last_attempt_at_ms),
        ("completed_at_ms", completed_at_ms),
    ):
        if value is not None:
            _validate_int(value, name, minimum=0)
    error_class = raw["error_class"]
    if error_class is not None and (
        not isinstance(error_class, str)
        or _ERROR_CLASS_RE.fullmatch(error_class) is None
    ):
        raise WorkerStateError("corrupt worker error_class")
    bindings_raw = raw["bindings"]
    if not isinstance(bindings_raw, list):
        raise WorkerStateError("corrupt worker bindings")
    bindings: list[tuple[int, str]] = []
    for pair in bindings_raw:
        if not isinstance(pair, list) or len(pair) != 2:
            raise WorkerStateError("corrupt worker binding pair")
        assoc_id = _validate_int(pair[0], "binding association_id", minimum=1)
        repo_key = pair[1]
        if (
            not isinstance(repo_key, str)
            or canonical_repository_from_identity(repo_key) is None
        ):
            raise WorkerStateError("corrupt worker binding repo")
        bindings.append((assoc_id, repo_key))
    if len(set(bindings)) != len(bindings):
        raise WorkerStateError("duplicate worker binding")
    completed_raw = raw["completed_bindings"]
    if not isinstance(completed_raw, list):
        raise WorkerStateError("corrupt worker completed_bindings")
    completed_bindings: list[tuple[int, str]] = []
    for pair in completed_raw:
        if not isinstance(pair, list) or len(pair) != 2:
            raise WorkerStateError("corrupt worker completed binding pair")
        assoc_id = _validate_int(
            pair[0], "completed binding association_id", minimum=1
        )
        repo_key = pair[1]
        if (
            not isinstance(repo_key, str)
            or canonical_repository_from_identity(repo_key) is None
        ):
            raise WorkerStateError("corrupt worker completed binding repo")
        completed_bindings.append((assoc_id, repo_key))
    if len(set(completed_bindings)) != len(completed_bindings):
        raise WorkerStateError("duplicate completed worker binding")
    if not set(completed_bindings).issubset(set(bindings)):
        raise WorkerStateError("completed worker binding not in captured bindings")
    if source != SOURCE_REPOSITORY and (bindings or completed_bindings):
        raise WorkerStateError("non-repository work cannot carry bindings")
    send_tokens_raw = raw["send_tokens"]
    if not isinstance(send_tokens_raw, list):
        raise WorkerStateError("corrupt worker send_tokens")
    send_tokens: list[int] = []
    for value in send_tokens_raw:
        token = _validate_int(value, "worker send token", minimum=1)
        if send_tokens and token <= send_tokens[-1]:
            raise WorkerStateError("worker send tokens are not increasing")
        send_tokens.append(token)
    if len(send_tokens) > 1000:
        raise WorkerStateError("too many worker send tokens")
    grants_raw = raw["send_grants"]
    if not isinstance(grants_raw, list) or len(grants_raw) != len(send_tokens):
        raise WorkerStateError("corrupt worker send_grants")
    grant_fields = {
        "token",
        "lease_token",
        "provider",
        "arxiv_id",
        "version",
        "association_id",
        "repo_key",
        "admitted_at_ms",
        "lease_expires_at_ms",
        "dispatched_at_ms",
        "started_at_ms",
    }
    send_grants: list[WorkerSendGrant] = []
    binding_set = set(bindings)
    for index, grant_raw in enumerate(grants_raw):
        if not isinstance(grant_raw, Mapping) or set(grant_raw.keys()) != grant_fields:
            raise WorkerStateError("corrupt worker send grant shape")
        token = _validate_int(grant_raw["token"], "grant token", minimum=1)
        if token != send_tokens[index]:
            raise WorkerStateError("worker grant token mismatch")
        grant_lease_token = _validate_int(
            grant_raw["lease_token"], "grant lease_token", minimum=1
        )
        if grant_raw["provider"] != provider:
            raise WorkerStateError("worker grant provider mismatch")
        if grant_raw["arxiv_id"] != arxiv_id:
            raise WorkerStateError("worker grant arxiv_id mismatch")
        grant_version = optional_version(grant_raw["version"], 0)
        if source == SOURCE_CITATION:
            if grant_version is not None:
                raise WorkerStateError("citation grant cannot have version")
        elif grant_version != target_version:
            raise WorkerStateError("worker grant version mismatch")
        assoc_id = grant_raw["association_id"]
        repo_key = grant_raw["repo_key"]
        if assoc_id is None and repo_key is None:
            grant_binding = None
        else:
            if isinstance(assoc_id, bool) or not isinstance(assoc_id, int):
                raise WorkerStateError("corrupt worker grant association")
            if (
                not isinstance(repo_key, str)
                or canonical_repository_from_identity(repo_key) is None
            ):
                raise WorkerStateError("corrupt worker grant repo")
            grant_binding = (int(assoc_id), repo_key)
            if source != SOURCE_REPOSITORY or grant_binding not in binding_set:
                raise WorkerStateError("worker grant binding mismatch")
        if source == SOURCE_REPOSITORY and grant_binding is None:
            raise WorkerStateError("repository grant requires binding")
        admitted = _validate_int(
            grant_raw["admitted_at_ms"], "grant admitted_at_ms", minimum=0
        )
        expires = _validate_int(
            grant_raw["lease_expires_at_ms"],
            "grant lease_expires_at_ms",
            minimum=0,
        )
        if expires <= admitted:
            raise WorkerStateError("corrupt worker grant deadline")
        dispatched_raw = grant_raw["dispatched_at_ms"]
        dispatched_at_ms: int | None = None
        if dispatched_raw is not None:
            dispatched_at_ms = _validate_int(
                dispatched_raw, "grant dispatched_at_ms", minimum=0
            )
            if dispatched_at_ms < admitted or dispatched_at_ms >= expires:
                raise WorkerStateError("corrupt worker grant dispatch time")
        started_raw = grant_raw["started_at_ms"]
        started_at_ms: int | None = None
        if started_raw is not None:
            started_at_ms = _validate_int(
                started_raw, "grant started_at_ms", minimum=0
            )
            if (
                dispatched_at_ms is None
                or started_at_ms < dispatched_at_ms
                or started_at_ms >= expires
            ):
                raise WorkerStateError("corrupt worker grant start time")
        send_grants.append(
            WorkerSendGrant(
                token=token,
                lease_token=grant_lease_token,
                provider=provider,
                arxiv_id=arxiv_id,
                version=grant_version,
                association_id=grant_binding[0] if grant_binding else None,
                repo_key=grant_binding[1] if grant_binding else None,
                admitted_at_ms=admitted,
                lease_expires_at_ms=expires,
                dispatched_at_ms=dispatched_at_ms,
                started_at_ms=started_at_ms,
            )
        )
    created_at_ms = _validate_int(raw["created_at_ms"], "created_at_ms", minimum=0)
    updated_at_ms = _validate_int(raw["updated_at_ms"], "updated_at_ms", minimum=0)

    if status == WORK_STATUS_PENDING:
        if (
            last_outcome is not None
            or attempt_count != 0
            or lease_owner is not None
            or lease_token is not None
            or lease_expires_at_ms is not None
            or next_retry_at is not None
            or completed_at_ms is not None
            or error_class is not None
        ):
            raise WorkerStateError("corrupt pending worker item")
    elif status == WORK_STATUS_LEASED:
        if (
            last_outcome is not None
            or attempt_count < 1
            or lease_owner is None
            or lease_token is None
            or lease_expires_at_ms is None
            or next_retry_at is not None
            or completed_at_ms is not None
            or error_class is not None
            or last_attempt_at_ms is None
        ):
            raise WorkerStateError("corrupt leased worker item")
    elif status == WORK_STATUS_RETRY_WAIT:
        if (
            last_outcome not in RETRY_WORK_OUTCOMES
            or lease_owner is not None
            or lease_token is not None
            or lease_expires_at_ms is not None
            or next_retry_at is None
            or completed_at_ms is not None
        ):
            raise WorkerStateError("corrupt retry worker item")
    else:
        if (
            last_outcome not in TERMINAL_WORK_OUTCOMES
            or lease_owner is not None
            or lease_token is not None
            or lease_expires_at_ms is not None
            or next_retry_at is not None
            or completed_at_ms is None
        ):
            raise WorkerStateError("corrupt terminal worker item")
    if attempt_count == 0 and last_attempt_at_ms is not None:
        raise WorkerStateError("corrupt worker attempt timestamp")
    if attempt_count > 0 and last_attempt_at_ms is None:
        raise WorkerStateError("corrupt worker attempt timestamp")
    return WorkerWorkItem(
        work_id=work_id,
        run_id=run_id,
        position=position,
        target_position=target_position,
        source=source,
        provider=provider,
        arxiv_id=arxiv_id,
        target_version=target_version,
        target_outcome=target_outcome,
        target_reason=target_reason,
        requested_version=requested_version,
        displayed_version=displayed_version,
        arxiv_version=arxiv_version,
        paper_scoped=paper_scoped,
        version_scoped=version_scoped,
        depends_on=depends_on,
        status=status,
        last_outcome=last_outcome,
        attempt_count=attempt_count,
        lease_owner=lease_owner,
        lease_token=lease_token,
        lease_expires_at_ms=lease_expires_at_ms,
        next_retry_at=next_retry_at,
        bindings=tuple(bindings),
        completed_bindings=tuple(completed_bindings),
        send_tokens=tuple(send_tokens),
        send_grants=tuple(send_grants),
        last_attempt_at_ms=last_attempt_at_ms,
        completed_at_ms=completed_at_ms,
        error_class=error_class,
        created_at_ms=created_at_ms,
        updated_at_ms=updated_at_ms,
    )


def _load_run_state_inner(conn: sqlite3.Connection, run_id: str) -> WorkerRunState:
    run_id = _validate_run_id(run_id)
    prefix = _run_prefix(run_id)
    rows = conn.execute(
        """SELECT key, value FROM schema_meta
           WHERE substr(key, 1, ?) = ?
           ORDER BY key ASC""",
        (len(prefix), prefix),
    ).fetchall()
    if not rows:
        raise WorkerStateError(f"worker run {run_id!r} not found")
    meta_raw: Any | None = None
    targets_raw: Any | None = None
    budgets: dict[str, WorkerBudgetState] = {}
    work_map: dict[int, Any] = {}
    for row in rows:
        key = str(row["key"])
        try:
            value = parse_json_strict(str(row["value"]))
        except Exception as exc:
            raise WorkerStateError("corrupt worker JSON state") from exc
        if key == prefix + "meta":
            if meta_raw is not None:
                raise WorkerStateError("duplicate worker meta")
            meta_raw = value
            continue
        if key == prefix + "targets":
            if targets_raw is not None:
                raise WorkerStateError("duplicate worker target snapshot")
            targets_raw = value
            continue
        if key.startswith(prefix + "budget:"):
            provider = key[len(prefix + "budget:") :]
            if provider not in KNOWN_PROVIDERS or provider in budgets:
                raise WorkerStateError("corrupt worker budget key")
            if (
                not isinstance(value, Mapping)
                or set(value.keys()) != _BUDGET_FIELDS
                or isinstance(value["format_version"], bool)
                or value["format_version"] != WORKER_FORMAT_VERSION
                or value["provider"] != provider
            ):
                raise WorkerStateError("corrupt worker budget shape")
            limit = _validate_int(
                value["limit"],
                "budget limit",
                minimum=0,
                maximum=MAX_PROVIDER_BUDGET,
            )
            used = _validate_int(
                value["used"], "budget used", minimum=0, maximum=MAX_PROVIDER_BUDGET
            )
            if used > limit:
                raise WorkerStateError("worker budget used exceeds limit")
            updated_at_ms = _validate_int(
                value["updated_at_ms"], "budget updated_at_ms", minimum=0
            )
            budgets[provider] = WorkerBudgetState(
                provider=provider,
                limit=limit,
                used=used,
                updated_at_ms=updated_at_ms,
            )
            continue
        if key.startswith(prefix + "work:"):
            if not isinstance(value, Mapping):
                raise WorkerStateError("corrupt worker work row")
            position_raw = value.get("position")
            if isinstance(position_raw, bool) or not isinstance(position_raw, int):
                raise WorkerStateError("corrupt worker work position")
            if _work_key(run_id, position_raw) != key:
                raise WorkerStateError("worker work key mismatch")
            if position_raw in work_map:
                raise WorkerStateError("duplicate worker work row")
            # Parse after meta to know counts; store raw for second pass.
            work_map[position_raw] = value  # type: ignore[assignment]
            continue
        raise WorkerStateError("unknown worker state key")
    if meta_raw is None or not isinstance(meta_raw, Mapping) or set(meta_raw.keys()) != _META_FIELDS:
        raise WorkerStateError("corrupt worker run metadata")
    if (
        isinstance(meta_raw["format_version"], bool)
        or meta_raw["format_version"] != WORKER_FORMAT_VERSION
    ):
        raise WorkerStateError("unsupported worker metadata version")
    if meta_raw["run_id"] != run_id:
        raise WorkerStateError("worker metadata run mismatch")
    previous_run_id = meta_raw["previous_run_id"]
    if previous_run_id is not None:
        previous_run_id = _validate_run_id(previous_run_id)
    earliest_retry_at_ms = meta_raw["earliest_retry_at_ms"]
    if earliest_retry_at_ms is not None:
        earliest_retry_at_ms = _validate_int(
            earliest_retry_at_ms, "earliest_retry_at_ms", minimum=0
        )
    retired = meta_raw["retired"]
    if not isinstance(retired, bool):
        raise WorkerStateError("corrupt worker retired flag")
    successor_run_id = meta_raw["successor_run_id"]
    if successor_run_id is not None:
        successor_run_id = _validate_run_id(successor_run_id)
    if retired != (successor_run_id is not None):
        raise WorkerStateError("corrupt worker retirement state")
    if targets_raw is None:
        raise WorkerStateError("worker run is missing frozen target snapshot")
    try:
        frozen_target_set = deserialize_target_set(targets_raw)
    except TargetSetError as exc:
        raise WorkerStateError("corrupt frozen worker target snapshot") from exc
    mode = meta_raw["target_mode"]
    if mode not in ("displayed", "explicit"):
        raise WorkerStateError("corrupt worker target_mode")
    target_count = _validate_int(
        meta_raw["target_count"],
        "target_count",
        maximum=MAX_TARGET_SET_SIZE,
    )
    work_count = _validate_int(
        meta_raw["work_count"], "work_count", maximum=MAX_WORK_ITEMS
    )
    if mode == "explicit" and target_count == 0:
        raise WorkerStateError("invalid explicit worker run target count")
    if frozen_target_set.mode != mode or len(frozen_target_set.targets) != target_count:
        raise WorkerStateError("frozen target snapshot does not match worker metadata")
    expected_items = _work_items_from_target_set(frozen_target_set, run_id, 0)
    if len(expected_items) != work_count:
        raise WorkerStateError("worker work count does not match frozen targets")
    expected_by_position = {item.position: item for item in expected_items}
    lease_ms = _validate_delay_ms(meta_raw["lease_ms"], "lease_ms")
    retry_delay_ms = _validate_delay_ms(
        meta_raw["retry_delay_ms"], "retry_delay_ms"
    )
    budget_retry_ms = _validate_delay_ms(
        meta_raw["budget_retry_ms"], "budget_retry_ms"
    )
    created_at_ms = _validate_int(meta_raw["created_at_ms"], "created_at_ms", minimum=0)
    updated_at_ms = _validate_int(meta_raw["updated_at_ms"], "updated_at_ms", minimum=0)
    next_lease_token = _validate_int(
        meta_raw["next_lease_token"], "next_lease_token", minimum=0
    )
    if set(budgets.keys()) != set(KNOWN_PROVIDERS):
        raise WorkerStateError("worker run is missing provider budgets")
    if len(work_map) != work_count:
        raise WorkerStateError("worker work row count mismatch")
    items: list[WorkerWorkItem] = []
    for position in range(work_count):
        if position not in work_map:
            raise WorkerStateError("worker work positions are not contiguous")
        parsed = _parse_work(
            work_map[position],
            run_id=run_id,
            expected_position=position,
            work_count=work_count,
            target_count=target_count,
        )
        expected = expected_by_position.get(position)
        if expected is None:
            raise WorkerStateError("worker work row has no frozen target")
        for field_name in (
            "work_id",
            "position",
            "target_position",
            "source",
            "provider",
            "arxiv_id",
            "target_version",
            "target_outcome",
            "target_reason",
            "requested_version",
            "displayed_version",
            "arxiv_version",
            "paper_scoped",
            "version_scoped",
            "depends_on",
        ):
            if getattr(parsed, field_name) != getattr(expected, field_name):
                raise WorkerStateError(
                    "worker work row does not match frozen target identity"
                )
        items.append(parsed)
    items.sort(key=lambda item: item.position)
    order_keys = [
        (item.target_position, SOURCE_ORDER[item.source]) for item in items
    ]
    if order_keys != sorted(order_keys):
        raise WorkerStateError("worker work ordering is invalid")
    by_id = {item.work_id: item for item in items}
    if len(by_id) != len(items):
        raise WorkerStateError("duplicate worker work_id")
    for item in items:
        if item.depends_on is not None:
            dep = by_id.get(item.depends_on)
            if dep is None:
                raise WorkerStateError("worker dependency missing")
        if item.lease_token is not None and item.lease_token > next_lease_token:
            raise WorkerStateError("worker lease token exceeds sequence")
    return WorkerRunState(
        run_id=run_id,
        target_mode=mode,
        target_count=target_count,
        work_count=work_count,
        lease_ms=lease_ms,
        retry_delay_ms=retry_delay_ms,
        budget_retry_ms=budget_retry_ms,
        created_at_ms=created_at_ms,
        updated_at_ms=updated_at_ms,
        next_lease_token=next_lease_token,
        budgets=budgets,
        items=tuple(items),
        target_set=frozen_target_set,
        previous_run_id=previous_run_id,
        earliest_retry_at_ms=earliest_retry_at_ms,
        retired=retired,
        successor_run_id=successor_run_id,
    )


def _load_run_state(conn: sqlite3.Connection, run_id: str) -> WorkerRunState:
    try:
        return _load_run_state_inner(conn, run_id)
    except WorkerStateError:
        raise
    except WorkerError as exc:
        raise WorkerStateError("corrupt persisted worker state") from exc


def _work_items_from_target_set(
    target_set: TargetSet, run_id: str, now_ms: int
) -> list[WorkerWorkItem]:
    items: list[WorkerWorkItem] = []
    position = 0
    for target in target_set.targets:
        sources: list[str] = []
        for job in target.job_kinds:
            if job == TARGET_JOB_CITATION:
                sources.append(SOURCE_CITATION)
            elif job == TARGET_JOB_VERSION:
                sources.extend((SOURCE_ARXIV, SOURCE_REPOSITORY))
            else:
                raise WorkerStateError(f"unsupported target job kind: {job!r}")
        # Keep canonical source order per target.
        ordered_sources = sorted(set(sources), key=lambda s: SOURCE_ORDER[s])
        arxiv_work_id: str | None = None
        for source in ordered_sources:
            work_id = _work_id_for(target.position, source)
            if source == SOURCE_REPOSITORY:
                if arxiv_work_id is None:
                    arxiv_work_id = _work_id_for(
                        target.position, SOURCE_ARXIV
                    )
                depends_on = arxiv_work_id
                target_version = target.arxiv_version
                if target_version is None or target_version <= 0:
                    raise WorkerStateError("version target missing resolved version")
            else:
                depends_on = None
                target_version = None
                if source == SOURCE_ARXIV:
                    if target.arxiv_version is None or target.arxiv_version <= 0:
                        raise WorkerStateError(
                            "version target missing resolved version"
                        )
                    target_version = target.arxiv_version
                    arxiv_work_id = work_id
            if position >= MAX_WORK_ITEMS:
                raise WorkerStateError("worker work limit exceeded")
            items.append(
                WorkerWorkItem(
                    work_id=work_id,
                    run_id=run_id,
                    position=position,
                    target_position=target.position,
                    source=source,
                    provider=SOURCE_PROVIDER[source],
                    arxiv_id=target.arxiv_id,
                    target_version=target_version,
                    target_outcome=target.outcome,
                    target_reason=target.reason,
                    requested_version=target.requested_version,
                    displayed_version=target.displayed_version,
                    arxiv_version=target.arxiv_version,
                    paper_scoped=target.paper_scoped,
                    version_scoped=target.version_scoped,
                    depends_on=depends_on,
                    status=WORK_STATUS_PENDING,
                    last_outcome=None,
                    attempt_count=0,
                    lease_owner=None,
                    lease_token=None,
                    lease_expires_at_ms=None,
                    next_retry_at=None,
                    bindings=(),
                    completed_bindings=(),
                    send_tokens=(),
                    send_grants=(),
                    last_attempt_at_ms=None,
                    completed_at_ms=None,
                    error_class=None,
                    created_at_ms=now_ms,
                    updated_at_ms=now_ms,
                )
            )
            position += 1
    return items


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
    """Create or load one durable worker run over the persisted task5a target set."""
    run_id = _validate_run_id(run_id)
    lease = _validate_delay_ms(lease_ms, "lease_ms")
    retry = _validate_delay_ms(retry_delay_ms, "retry_delay_ms")
    budget_retry = _validate_delay_ms(budget_retry_ms, "budget_retry_ms")
    normalized_budgets = _normalize_budgets(budgets)
    clock = _resolve_clock(now_ms=now_ms, clock_ms=clock_ms)
    target_set = load_target_set(conn)
    if target_set is None:
        raise WorkerError("persisted task5a target set is required")
    if len(target_set.targets) > MAX_TARGET_SET_SIZE:
        raise WorkerError("persisted target set exceeds worker limit")
    with write_tx(conn):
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


def inspect_worker_run(conn: sqlite3.Connection, run_id: str = "default") -> WorkerRunState:
    run_id = _validate_run_id(run_id)
    with _read_snapshot(conn):
        return _load_run_state(conn, run_id)

def create_successor_worker_run(
    conn: sqlite3.Connection,
    *,
    previous_run_id: str,
    run_id: str,
    now_ms: int | None = None,
    clock_ms: Callable[[], int] | None = None,
    lease_ms: int | None = None,
    retry_delay_ms: int | None = None,
    budget_retry_ms: int | None = None,
    budgets: Mapping[str, int] | None = None,
) -> WorkerRunState:
    """Create a fresh-counter successor run over the predecessor's frozen targets."""
    previous_run_id = _validate_run_id(previous_run_id)
    run_id = _validate_run_id(run_id)
    if run_id == previous_run_id:
        raise WorkerError("successor run_id must differ from previous_run_id")
    clock = _resolve_clock(now_ms=now_ms, clock_ms=clock_ms)
    budget_overrides: dict[str, int] = {}
    if budgets is not None:
        if not isinstance(budgets, Mapping):
            raise WorkerError("budgets must be a mapping of provider to limit")
        for provider, raw_limit in budgets.items():
            if provider not in KNOWN_PROVIDERS:
                raise WorkerError(f"unknown provider budget: {provider!r}")
            budget_overrides[provider] = _validate_int(
                raw_limit,
                f"budget[{provider}]",
                minimum=0,
                maximum=MAX_PROVIDER_BUDGET,
            )
    with write_tx(conn):
        now = clock()
        previous = _load_run_state(conn, previous_run_id)
        if previous.successor_run_id is not None:
            if previous.successor_run_id != run_id:
                raise WorkerError("previous run already handed off to another successor")
        existing_row = conn.execute(
            "SELECT 1 FROM schema_meta WHERE key=?", (_meta_key(run_id),)
        ).fetchone()
        if existing_row is not None:
            existing = _load_run_state(conn, run_id)
            if existing.previous_run_id != previous_run_id:
                raise WorkerError("worker run already exists for a different predecessor")
            if budget_overrides and any(
                existing.budgets[provider].limit != limit
                for provider, limit in budget_overrides.items()
            ):
                raise WorkerError("successor run already exists with different budgets")
            return existing
        if previous.successor_run_id is not None:
            raise WorkerError("previous run already handed off to another successor")
        for item in previous.items:
            if (
                item.status == WORK_STATUS_LEASED
                and item.lease_expires_at_ms is not None
                and item.lease_expires_at_ms > now
            ):
                raise WorkerError("previous run has active leases")
        new_lease = (
            previous.lease_ms
            if lease_ms is None
            else _validate_delay_ms(lease_ms, "lease_ms")
        )
        new_retry = (
            previous.retry_delay_ms
            if retry_delay_ms is None
            else _validate_delay_ms(retry_delay_ms, "retry_delay_ms")
        )
        new_budget_retry = (
            previous.budget_retry_ms
            if budget_retry_ms is None
            else _validate_delay_ms(budget_retry_ms, "budget_retry_ms")
        )
        new_limits = {
            provider: previous.budgets[provider].limit
            for provider in KNOWN_PROVIDERS
        }
        new_limits.update(budget_overrides)
        expected_items = _work_items_from_target_set(
            previous.target_set, run_id, now
        )
        previous_budgets = dict(previous.budgets)
        previous_refunds: dict[str, int] = {}
        cleaned_previous_items: dict[str, WorkerWorkItem] = {}
        for prev_item in previous.items:
            undispatched = [
                grant
                for grant in prev_item.send_grants
                if grant.started_at_ms is None
            ]
            if not undispatched:
                cleaned_previous_items[prev_item.work_id] = prev_item
                continue
            removed_tokens = {grant.token for grant in undispatched}
            cleaned = replace(
                prev_item,
                send_tokens=tuple(
                    token
                    for token in prev_item.send_tokens
                    if token not in removed_tokens
                ),
                send_grants=tuple(
                    grant
                    for grant in prev_item.send_grants
                    if grant.token not in removed_tokens
                ),
                updated_at_ms=now,
            )
            cleaned_previous_items[prev_item.work_id] = cleaned
            previous_refunds[prev_item.provider] = (
                previous_refunds.get(prev_item.provider, 0) + len(undispatched)
            )
        for provider, refund_count in sorted(previous_refunds.items()):
            budget = previous_budgets[provider]
            previous_budgets[provider] = replace(
                budget,
                used=max(0, int(budget.used) - refund_count),
                updated_at_ms=now,
            )
            _write_budget_for_run(
                conn, previous_run_id, previous_budgets[provider]
            )
        previous_by_id = cleaned_previous_items
        for prev_item in previous.items:
            cleaned = cleaned_previous_items[prev_item.work_id]
            if cleaned != prev_item:
                _write_work(conn, cleaned)
        new_items: list[WorkerWorkItem] = []
        for expected_item in expected_items:
            prev = previous_by_id.get(expected_item.work_id)
            if prev is None:
                raise WorkerStateError("previous run is missing frozen work item")
            if prev.status == WORK_STATUS_TERMINAL:
                updated = replace(
                    expected_item,
                    status=WORK_STATUS_TERMINAL,
                    last_outcome=prev.last_outcome,
                    attempt_count=prev.attempt_count,
                    lease_owner=None,
                    lease_token=None,
                    lease_expires_at_ms=None,
                    next_retry_at=None,
                    bindings=prev.bindings,
                    completed_bindings=prev.completed_bindings,
                    send_tokens=prev.send_tokens,
                    send_grants=prev.send_grants,
                    last_attempt_at_ms=prev.last_attempt_at_ms,
                    completed_at_ms=prev.completed_at_ms,
                    error_class=prev.error_class,
                    created_at_ms=now,
                    updated_at_ms=now,
                )
            elif prev.status == WORK_STATUS_LEASED:
                updated = replace(
                    expected_item,
                    status=WORK_STATUS_RETRY_WAIT,
                    last_outcome=WORK_OUTCOME_FAILED,
                    attempt_count=prev.attempt_count,
                    lease_owner=None,
                    lease_token=None,
                    lease_expires_at_ms=None,
                    next_retry_at=now,
                    bindings=prev.bindings,
                    completed_bindings=prev.completed_bindings,
                    send_tokens=(),
                    send_grants=(),
                    last_attempt_at_ms=prev.last_attempt_at_ms,
                    completed_at_ms=None,
                    error_class="lease_expired",
                    created_at_ms=now,
                    updated_at_ms=now,
                )
            elif prev.status == WORK_STATUS_RETRY_WAIT:
                updated = replace(
                    expected_item,
                    status=WORK_STATUS_RETRY_WAIT,
                    last_outcome=prev.last_outcome,
                    attempt_count=prev.attempt_count,
                    lease_owner=None,
                    lease_token=None,
                    lease_expires_at_ms=None,
                    next_retry_at=prev.next_retry_at,
                    bindings=prev.bindings,
                    completed_bindings=prev.completed_bindings,
                    send_tokens=(),
                    send_grants=(),
                    last_attempt_at_ms=prev.last_attempt_at_ms,
                    completed_at_ms=None,
                    error_class=prev.error_class,
                    created_at_ms=now,
                    updated_at_ms=now,
                )
            else:
                updated = replace(
                    expected_item,
                    attempt_count=prev.attempt_count,
                    bindings=prev.bindings,
                    completed_bindings=prev.completed_bindings,
                    send_tokens=(),
                    send_grants=(),
                    last_attempt_at_ms=prev.last_attempt_at_ms,
                    created_at_ms=now,
                    updated_at_ms=now,
                )
            new_items.append(updated)
        budgets_state = {
            provider: WorkerBudgetState(
                provider=provider,
                limit=new_limits[provider],
                used=0,
                updated_at_ms=now,
            )
            for provider in KNOWN_PROVIDERS
        }
        state = WorkerRunState(
            run_id=run_id,
            target_mode=previous.target_mode,
            target_count=previous.target_count,
            work_count=len(new_items),
            lease_ms=new_lease,
            retry_delay_ms=new_retry,
            budget_retry_ms=new_budget_retry,
            created_at_ms=now,
            updated_at_ms=now,
            next_lease_token=0,
            budgets=budgets_state,
            items=tuple(new_items),
            target_set=previous.target_set,
            previous_run_id=previous_run_id,
            earliest_retry_at_ms=_earliest_retry_at_ms(tuple(new_items)),
        )
        _write_targets_snapshot(conn, run_id, previous.target_set)
        _write_meta(conn, state)
        for provider in sorted(KNOWN_PROVIDERS):
            _write_budget_for_run(conn, run_id, budgets_state[provider])
        for item in new_items:
            _write_work(conn, item)
        _write_meta(
            conn,
            replace(
                previous,
                retired=True,
                successor_run_id=run_id,
                updated_at_ms=now,
            ),
        )
        return state
