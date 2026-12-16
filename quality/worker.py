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
from quality.targets import (
    MAX_TARGET_SET_SIZE,
    TARGET_JOB_CITATION,
    TARGET_JOB_VERSION,
    TARGET_OUTCOMES,
    TARGET_REASONS,
    TargetSet,
    load_target_set,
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
WORK_OUTCOMES = frozenset(
    {
        WORK_OUTCOME_ACCEPTED,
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


@dataclass(frozen=True)
class WorkerFetchResult:
    outcome: str
    commit: Callable[[sqlite3.Connection], Any] | None = field(
        default=None, repr=False, compare=False
    )
    provider_outcome: str | None = None
    retry_after_ms: int | None = None
    next_retry_at: int | None = None
    error_class: str | None = None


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

    def consume_send(self, provider: str | None = None) -> bool:
        chosen = self.item.provider if provider is None else provider
        return _consume_worker_send(
            self._conn,
            run_id=self.run_id,
            work_id=self.item.work_id,
            owner_id=self.owner_id,
            lease_token=self.lease_token,
            provider=chosen,
            now_ms=self._clock(),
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
    pass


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
        "last_attempt_at_ms": item.last_attempt_at_ms,
        "completed_at_ms": item.completed_at_ms,
        "error_class": item.error_class,
        "created_at_ms": item.created_at_ms,
        "updated_at_ms": item.updated_at_ms,
    }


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
            or (
                last_outcome
                in (WORK_OUTCOME_RETRYABLE, WORK_OUTCOME_FAILED)
                and attempt_count < 1
            )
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
        )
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


def _claim_next_work(
    conn: sqlite3.Connection,
    *,
    run_id: str,
    owner_id: str,
    now_ms: int,
    clock: Callable[[], int],
    store_dir: str,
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
            if item.depends_on is not None:
                dep = by_id.get(item.depends_on)
                if dep is None:
                    raise WorkerStateError("worker dependency missing")
                if dep.status != WORK_STATUS_TERMINAL:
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
                    completed_at_ms=None,
                    error_class=None,
                    updated_at_ms=now_ms,
                )
                items[idx] = updated
                by_id[updated.work_id] = updated
                modified.append(updated)
                continue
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
            if item.source == SOURCE_REPOSITORY:
                bindings = _open_repository_bindings(
                    conn, item.arxiv_id, int(item.target_version or 0)
                )
                if not bindings:
                    updated = replace(
                        item,
                        status=WORK_STATUS_TERMINAL,
                        last_outcome=WORK_OUTCOME_DECLARATION_MISSING,
                        lease_owner=None,
                        lease_token=None,
                        lease_expires_at_ms=None,
                        next_retry_at=None,
                        bindings=(),
                        completed_at_ms=now_ms,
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
    now_ms: int,
) -> bool:
    if provider not in KNOWN_PROVIDERS:
        raise WorkerError(f"unknown provider: {provider!r}")
    with write_tx(conn):
        state = _load_run_state(conn, run_id)
        item = next((item for item in state.items if item.work_id == work_id), None)
        if (
            item is None
            or item.status != WORK_STATUS_LEASED
            or item.lease_token != lease_token
            or item.lease_owner != owner_id
        ):
            return False
        if provider != item.provider:
            raise WorkerError("worker budget provider mismatch")
        budget = state.budgets[provider]
        if budget.used >= budget.limit:
            return False
        updated_budget = replace(
            budget,
            used=budget.used + 1,
            updated_at_ms=now_ms,
        )
        _write_budget_for_run(conn, run_id, updated_budget)
        return True


def _normalize_result(result: Any, retry_delay_ms: int) -> WorkerFetchResult:
    if not isinstance(result, WorkerFetchResult):
        return WorkerFetchResult(
            outcome=WORK_OUTCOME_FAILED,
            error_class="invalid_result",
            next_retry_at=None,
            retry_after_ms=retry_delay_ms,
        )
    outcome = result.outcome
    if not isinstance(outcome, str) or outcome not in WORK_OUTCOMES:
        return WorkerFetchResult(
            outcome=WORK_OUTCOME_FAILED,
            error_class="invalid_result",
            retry_after_ms=retry_delay_ms,
        )
    commit = result.commit
    if commit is not None and not callable(commit):
        return WorkerFetchResult(
            outcome=WORK_OUTCOME_FAILED,
            error_class="invalid_result",
            retry_after_ms=retry_delay_ms,
        )
    provider_outcome = result.provider_outcome
    if provider_outcome is not None and (
        not isinstance(provider_outcome, str)
        or provider_outcome not in PROVIDER_FAILURE_OUTCOMES
    ):
        return WorkerFetchResult(
            outcome=WORK_OUTCOME_FAILED,
            error_class="invalid_result",
            retry_after_ms=retry_delay_ms,
        )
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
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_FAILED,
                error_class="invalid_result",
                retry_after_ms=retry_delay_ms,
            )
    next_retry = result.next_retry_at
    if next_retry is not None:
        try:
            next_retry = _validate_int(next_retry, "next_retry_at", minimum=0)
        except WorkerError:
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_FAILED,
                error_class="invalid_result",
                retry_after_ms=retry_delay_ms,
            )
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
            if outcome in (WORK_OUTCOME_ACCEPTED, WORK_OUTCOME_TERMINAL, WORK_OUTCOME_NO_RECORD)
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
    # retryable or failed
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
    now_ms: int,
    policy: FreshnessPolicy,
) -> tuple[str, WorkerWorkItem | None]:
    try:
        with write_tx(conn):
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
            subject_error = _subject_error(conn, item)
            if subject_error is None and item.source == SOURCE_REPOSITORY:
                current = set(
                    _open_repository_bindings(
                        conn, item.arxiv_id, int(item.target_version or 0)
                    )
                )
                if not item.bindings or any(
                    binding not in current for binding in item.bindings
                ):
                    subject_error = WORK_OUTCOME_DECLARATION_MISSING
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
                _write_meta(conn, replace(state, updated_at_ms=now_ms))
                return "settled", terminal
            if normalized.commit is not None:
                try:
                    commit_result = normalized.commit(conn)
                    if (
                        commit_result is not None
                        and getattr(commit_result, "accepted", None) is False
                    ):
                        raise _SettlementCommitFailed("commit rejected")
                except _SettlementCommitFailed:
                    raise
                except Exception as exc:
                    raise _SettlementCommitFailed("commit failed") from exc
            updated = _apply_result(
                conn,
                state,
                item,
                normalized,
                now_ms=now_ms,
                policy=policy,
            )
            _write_work(conn, updated)
            _write_meta(conn, replace(state, updated_at_ms=now_ms))
            return "settled", updated
    except _SettlementCommitFailed:
        return _mark_commit_failed(
            conn,
            run_id=run_id,
            owner_id=owner_id,
            lease_token=lease_token,
            work_id=work_id,
            now_ms=now_ms,
        )


def _mark_commit_failed(
    conn: sqlite3.Connection,
    *,
    run_id: str,
    owner_id: str,
    lease_token: int,
    work_id: str,
    now_ms: int,
) -> tuple[str, WorkerWorkItem | None]:
    with write_tx(conn):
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
        updated = _cleared_lease(
            item,
            now_ms,
            status=WORK_STATUS_RETRY_WAIT,
            last_outcome=WORK_OUTCOME_FAILED,
            next_retry_at=now_ms + state.retry_delay_ms,
            completed_at_ms=None,
            error_class="commit_failed",
        )
        _write_work(conn, updated)
        _write_meta(conn, replace(state, updated_at_ms=now_ms))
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
    # Validate run existence and state up front.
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
        settle_now = clock()
        status, _item = _settle_claim(
            conn,
            run_id=run_id,
            owner_id=owner_id_value,
            lease_token=ctx.lease_token,
            work_id=ctx.item.work_id,
            result=result,
            now_ms=settle_now,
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
