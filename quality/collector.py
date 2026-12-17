"""Independent scheduled quality-evidence collector over metadata-only adapters."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import sys
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping, Sequence

from acquisition.admission import SendRefused
from acquisition.arxiv import ArxivAttemptConfig
from acquisition.github import GitHubConfig, fetch_github_repository
from acquisition.semantic_scholar import (
    SemanticScholarConfig,
    fetch_semantic_scholar_citation,
)
from producer import arxiv_backfill
from publisher.selection import SelectionContext, resolve_selection_context
from quality.models import (
    CITATION_ACCEPTED,
    CITATION_ATTEMPT_OUTCOMES,
    CITATION_NOT_INDEXED,
    GITHUB_SOURCE,
    KNOWN_PROVIDERS,
    MAX_PROVIDER_RESPONSE_BYTES,
    PROVIDER_AUTH_FAILURE,
    PROVIDER_RATE_LIMITED,
    PROVIDER_SERVER_ERROR,
    REPOSITORY_ACCESSIBLE,
    REPOSITORY_ARCHIVED,
    REPOSITORY_ATTEMPT_OUTCOMES,
    REPOSITORY_INACCESSIBLE,
    SEMANTIC_SCHOLAR_SOURCE,
    SQLITE_MAX_INT,
)
from quality.publication_state import (
    has_due_freshness_events,
    process_due_freshness_transitions,
)
from quality.storage import get_provider_state, provider_wait_until
from quality.targets import (
    MAX_TARGET_SET_SIZE,
    TARGET_JOB_CITATION,
    TARGET_JOB_VERSION,
    TargetSetError,
    create_target_set,
    load_target_set,
)
from quality.worker import (
    DEFAULT_BUDGET_RETRY_MS,
    DEFAULT_LEASE_MS,
    DEFAULT_RETRY_DELAY_MS,
    MAX_PROVIDER_BUDGET,
    MAX_WORK_ITEMS,
    SOURCE_ARXIV,
    SOURCE_CITATION,
    SOURCE_REPOSITORY,
    WORK_OUTCOME_ACCEPTED,
    WORK_OUTCOME_BUDGET_STOPPED,
    WORK_OUTCOME_NO_RECORD,
    WORK_OUTCOME_PROVIDER_PAUSED,
    WORK_OUTCOME_RETRYABLE,
    WORK_OUTCOME_TERMINAL,
    WorkerError,
    WorkerFetchResult,
    WorkerSettlement,
    initialize_worker_run,
    inspect_worker_run,
    run_quality_worker,
)
from quality.worker_init import apply_run_budget_caps, restore_run_budget_limits
from quality.worker_state import (
    MAX_WORKER_DELAY_MS,
    PROVIDER_FAILURE_OUTCOMES,
    WORKER_NAMESPACE,
    WORK_STATUS_TERMINAL,
    WORK_STATUSES,
    create_successor_worker_run,
    initialize_worker_run_from_target_set,
)
from quality.collector_schedule import (
    COLLECTOR_NAMESPACE,
    DEFAULT_FRESH_SHARE,
    CollectorScheduleError,
    build_family_selection,
    explicit_target_set_from_selector,
    family_unfinished_runs,
    next_available_run_id,
    page_displayed_targets,
    record_run_family,
    save_selection_progress,
)
from quality.collector_report import (
    build_report,
    provider_snapshot,
    redact_text,
)
from storage.config import get_store_dir
from storage.db import conn as db_conn, write_tx

DAY_MS = 24 * 60 * 60 * 1000
DEFAULT_RUN_TTL_MS = 7 * DAY_MS
DEFAULT_CLEANUP_MAX_RUNS = 20
DEFAULT_CLEANUP_MAX_CACHE = 100
DEFAULT_EXPIRY_SWEEP_LIMIT = 500
DEFAULT_MAX_EXPIRY_BATCHES = 100
_SAFE_ERROR_RE = re.compile(r"\A[a-z][a-z0-9_]{0,63}\Z")
_MAX_SECRET_LENGTH = 4096


class CollectorError(RuntimeError):
    """Raised for invalid collector configuration or unsafe output state."""


def _parse_bool(value: str | None, default: bool) -> bool:
    if value is None or not str(value).strip():
        return default
    text = str(value).strip().lower()
    if text in ("1", "true", "yes", "on"):
        return True
    if text in ("0", "false", "no", "off"):
        return False
    raise CollectorError("boolean setting must be 1/true/yes/on or 0/false/no/off")


def _parse_int(
    env: Mapping[str, str], name: str, default: int, *, minimum: int, maximum: int
) -> int:
    raw = env.get(name, "").strip()
    if not raw:
        return default
    if not re.fullmatch(r"[0-9]+", raw):
        raise CollectorError(f"{name} must be an integer in {minimum}..{maximum}")
    value = int(raw)
    if value < minimum or value > maximum:
        raise CollectorError(f"{name} must be an integer in {minimum}..{maximum}")
    return value


def _validated_secret(env: Mapping[str, str], name: str) -> None:
    raw = env.get(name, "")
    if raw is None:
        return
    if not isinstance(raw, str):
        raise CollectorError(f"{name} must be a string")
    if not raw:
        return
    if len(raw) > _MAX_SECRET_LENGTH or any(
        ord(ch) < 0x20 or ord(ch) == 0x7F for ch in raw
    ):
        raise CollectorError(f"{name} contains unsafe characters or is too long")
    if raw != raw.strip() or any(ch.isspace() for ch in raw):
        raise CollectorError(f"{name} must not contain whitespace")


def _safe_error_class(value: Any, fallback: str = "provider_error") -> str:
    if isinstance(value, str) and _SAFE_ERROR_RE.fullmatch(value):
        return value
    if isinstance(value, str):
        lowered = re.sub(r"[^a-z0-9_]+", "_", value.lower()).strip("_")
        lowered = lowered[:63] if lowered else ""
        if lowered and _SAFE_ERROR_RE.fullmatch(lowered):
            return lowered
    return fallback


@dataclass
class CollectorConfig:
    enabled: bool = False
    run_id: str = "quality-collector"
    lease_ms: int = DEFAULT_LEASE_MS
    retry_delay_ms: int = DEFAULT_RETRY_DELAY_MS
    budget_retry_ms: int = DEFAULT_BUDGET_RETRY_MS
    max_claims: int = 500
    citation_budget: int = 100
    arxiv_budget: int = 100
    repository_budget: int = 100
    run_ttl_ms: int = DEFAULT_RUN_TTL_MS
    cleanup_max_runs: int = DEFAULT_CLEANUP_MAX_RUNS
    cleanup_max_cache: int = DEFAULT_CLEANUP_MAX_CACHE
    expiry_sweep_limit: int = DEFAULT_EXPIRY_SWEEP_LIMIT
    max_expiry_batches: int = DEFAULT_MAX_EXPIRY_BATCHES
    semantic_config: SemanticScholarConfig = field(
        default_factory=SemanticScholarConfig
    )
    github_config: GitHubConfig = field(default_factory=GitHubConfig)
    arxiv_config: ArxivAttemptConfig = field(default_factory=ArxivAttemptConfig)
    _secrets: tuple[str, ...] = field(default=(), repr=False, compare=False)

    def __post_init__(self) -> None:
        secrets = list(self._secrets)
        for value in (
            self.semantic_config.api_key,
            self.github_config.token,
        ):
            if isinstance(value, str) and value and value not in secrets:
                secrets.append(value)
        self._secrets = tuple(secrets)

    @property
    def budgets(self) -> dict[str, int]:
        return {
            SEMANTIC_SCHOLAR_SOURCE: int(self.citation_budget),
            "arxiv": int(self.arxiv_budget),
            GITHUB_SOURCE: int(self.repository_budget),
        }

    @classmethod
    def from_env(
        cls,
        environ: Mapping[str, str] | None = None,
        *,
        enabled: bool | None = None,
    ) -> "CollectorConfig":
        env = os.environ if environ is None else environ
        for secret_name in ("SEMANTIC_SCHOLAR_API_KEY", "GITHUB_TOKEN"):
            _validated_secret(env, secret_name)
        raw_run_id = env.get("QUALITY_COLLECTOR_RUN_ID")
        run_text = str(raw_run_id).strip() if raw_run_id is not None else ""
        run_id = run_text or "quality-collector"
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", run_id):
            raise CollectorError("invalid QUALITY_COLLECTOR_RUN_ID")
        try:
            semantic_config = SemanticScholarConfig.from_env(env)
            github_config = GitHubConfig.from_env(env)
            arxiv_config = ArxivAttemptConfig.from_env(environ=env)
        except ValueError as exc:
            raise CollectorError(str(exc)) from exc
        for name, value in (
            ("SEMANTIC_SCHOLAR_MAX_RESPONSE_BYTES", semantic_config.max_response_bytes),
            ("GITHUB_MAX_RESPONSE_BYTES", github_config.max_response_bytes),
        ):
            if value <= 0 or value > MAX_PROVIDER_RESPONSE_BYTES:
                raise CollectorError(
                    f"{name} must be in 1..{MAX_PROVIDER_RESPONSE_BYTES}"
                )
        secret_values = tuple(
            str(env.get(name, "")).strip()
            for name in ("SEMANTIC_SCHOLAR_API_KEY", "GITHUB_TOKEN")
            if str(env.get(name, "")).strip()
        )
        config_enabled = _parse_bool(
            env.get("QUALITY_COLLECTOR_ENABLED"), False
        )
        return cls(
            enabled=config_enabled if enabled is None else bool(enabled),
            run_id=run_id,
            lease_ms=_parse_int(
                env,
                "QUALITY_COLLECTOR_LEASE_MS",
                DEFAULT_LEASE_MS,
                minimum=50,
                maximum=MAX_WORKER_DELAY_MS,
            ),
            retry_delay_ms=_parse_int(
                env,
                "QUALITY_COLLECTOR_RETRY_DELAY_MS",
                DEFAULT_RETRY_DELAY_MS,
                minimum=1,
                maximum=MAX_WORKER_DELAY_MS,
            ),
            budget_retry_ms=_parse_int(
                env,
                "QUALITY_COLLECTOR_BUDGET_RETRY_MS",
                DEFAULT_BUDGET_RETRY_MS,
                minimum=1,
                maximum=MAX_WORKER_DELAY_MS,
            ),
            max_claims=_parse_int(
                env,
                "QUALITY_COLLECTOR_MAX_CLAIMS",
                500,
                minimum=1,
                maximum=MAX_WORK_ITEMS,
            ),
            citation_budget=_parse_int(
                env,
                "QUALITY_COLLECTOR_CITATION_BUDGET",
                100,
                minimum=0,
                maximum=MAX_PROVIDER_BUDGET,
            ),
            arxiv_budget=_parse_int(
                env,
                "QUALITY_COLLECTOR_ARXIV_BUDGET",
                100,
                minimum=0,
                maximum=MAX_PROVIDER_BUDGET,
            ),
            repository_budget=_parse_int(
                env,
                "QUALITY_COLLECTOR_REPOSITORY_BUDGET",
                100,
                minimum=0,
                maximum=MAX_PROVIDER_BUDGET,
            ),
            run_ttl_ms=_parse_int(
                env,
                "QUALITY_CLEANUP_RUN_TTL_MS",
                DEFAULT_RUN_TTL_MS,
                minimum=0,
                maximum=10 * 365 * DAY_MS,
            ),
            cleanup_max_runs=_parse_int(
                env,
                "QUALITY_CLEANUP_MAX_RUNS",
                DEFAULT_CLEANUP_MAX_RUNS,
                minimum=0,
                maximum=1000,
            ),
            cleanup_max_cache=_parse_int(
                env,
                "QUALITY_CLEANUP_MAX_CACHE_ROWS",
                DEFAULT_CLEANUP_MAX_CACHE,
                minimum=0,
                maximum=10000,
            ),
            expiry_sweep_limit=_parse_int(
                env,
                "QUALITY_COLLECTOR_EXPIRY_SWEEP_LIMIT",
                DEFAULT_EXPIRY_SWEEP_LIMIT,
                minimum=1,
                maximum=5000,
            ),
            max_expiry_batches=_parse_int(
                env,
                "QUALITY_COLLECTOR_MAX_EXPIRY_BATCHES",
                DEFAULT_MAX_EXPIRY_BATCHES,
                minimum=1,
                maximum=10000,
            ),
            semantic_config=semantic_config,
            github_config=github_config,
            arxiv_config=arxiv_config,
            _secrets=secret_values,
        )


def _redact(text: Any, secrets: Sequence[str]) -> str:
    value = str(text)
    for secret in secrets:
        if secret:
            value = value.replace(secret, "[REDACTED]")
    return value[:1000]


def run_expiry_transitions(
    conn: sqlite3.Connection,
    now_ms: int,
    *,
    sweep_limit: int = DEFAULT_EXPIRY_SWEEP_LIMIT,
    max_batches: int = DEFAULT_MAX_EXPIRY_BATCHES,
) -> dict[str, Any]:
    """Consume bounded due freshness transitions independently of observations."""
    dates: set[str] = set()
    batches = 0
    while batches < max_batches and has_due_freshness_events(conn, now_ms):
        with write_tx(conn):
            marked = process_due_freshness_transitions(
                conn, int(now_ms), limit=int(sweep_limit)
            )
        batches += 1
        dates.update(str(date_str) for date_str in marked)
    return {
        "batches": batches,
        "dates_marked": sorted(dates),
        "remaining_due": bool(has_due_freshness_events(conn, now_ms)),
    }


def cleanup_collector_state(
    conn: sqlite3.Connection,
    now_ms: int,
    *,
    current_run_id: str | None = None,
    run_ttl_ms: int = DEFAULT_RUN_TTL_MS,
    max_runs: int = DEFAULT_CLEANUP_MAX_RUNS,
    max_cache_rows: int = DEFAULT_CLEANUP_MAX_CACHE,
) -> dict[str, Any]:
    """Bounded cleanup of old completed runs; cache expiry stays logical."""
    cutoff = int(now_ms) - max(0, int(run_ttl_ms))
    deleted_runs: list[str] = []
    deleted_run_rows = 0
    if max_runs > 0:
        prefix = f"{WORKER_NAMESPACE}:run:"
        meta_keys = conn.execute(
            """SELECT key, value FROM schema_meta
               WHERE substr(key, 1, ?) = ? AND key LIKE '%:meta'
               ORDER BY key ASC""",
            (len(prefix), prefix),
        ).fetchall()
        candidates: list[tuple[int, str, str]] = []
        for row in meta_keys:
            key = str(row["key"])
            run_id = key[len(prefix) : -len(":meta")]
            if not run_id or run_id == current_run_id:
                continue
            try:
                meta = json.loads(str(row["value"]))
            except Exception:
                continue
            updated = meta.get("updated_at_ms") if isinstance(meta, dict) else None
            if isinstance(updated, bool) or not isinstance(updated, int):
                continue
            if updated > cutoff:
                continue
            candidates.append((updated, run_id, f"{prefix}{run_id}:"))
        candidates.sort()
        for _updated, run_id, run_prefix in candidates[: int(max_runs)]:
            try:
                state = inspect_worker_run(conn, run_id)
            except Exception:
                continue
            if (
                any(item.status != WORK_STATUS_TERMINAL for item in state.items)
                and not state.retired
            ):
                continue
            family_prefix = f"{COLLECTOR_NAMESPACE}:run:{run_id}:"
            with write_tx(conn):
                count = int(
                    conn.execute(
                        "DELETE FROM schema_meta WHERE substr(key, 1, ?) = ?",
                        (len(run_prefix), run_prefix),
                    ).rowcount
                    or 0
                )
                conn.execute(
                    "DELETE FROM schema_meta WHERE substr(key, 1, ?) = ?",
                    (len(family_prefix), family_prefix),
                )
            deleted_runs.append(run_id)
            deleted_run_rows += count
    expired_cache_rows = 0
    if max_cache_rows > 0:
        rows = conn.execute(
            """SELECT 1 FROM quality_citation_attempts
               WHERE last_outcome=? AND no_record_until IS NOT NULL
                 AND no_record_until <= ?
               ORDER BY no_record_until ASC, rowid ASC LIMIT ?""",
            (CITATION_NOT_INDEXED, int(now_ms), int(max_cache_rows)),
        ).fetchall()
        expired_cache_rows = len(rows)
    return {
        "runs_deleted": deleted_runs,
        "run_rows_deleted": deleted_run_rows,
        "expired_cache_rows_deleted": 0,
        "expired_cache_rows_expired": expired_cache_rows,
    }


def _ctx_now_ms(ctx: Any) -> int:
    fn = getattr(ctx, "current_time_ms", None)
    if callable(fn):
        return int(fn())
    return int(getattr(ctx, "now_ms", 0))


class _CollectorSendGate:
    def __init__(
        self,
        ctx: Any,
        provider: str,
        *,
        binding: tuple[int, str] | None = None,
    ) -> None:
        self.ctx = ctx
        self.provider = provider
        self.binding = binding
        self.tokens: list[int] = []
        self.last_token: int | None = None

    def admit(self, deadline_mono: float | None = None) -> int:
        kwargs: dict[str, Any] = {"provider": self.provider}
        if self.binding is not None:
            kwargs["binding"] = self.binding
        if deadline_mono is not None:
            kwargs["operation_deadline_mono"] = float(deadline_mono)
        result = self.ctx.admit_send(**kwargs)
        if not isinstance(result, dict) or not result.get("allowed"):
            reason = (
                str(result.get("reason") or "send_refused")
                if isinstance(result, dict)
                else "send_refused"
            )
            wait = (
                result.get("wait_until_ms")
                if isinstance(result, dict)
                else None
            )
            raise SendRefused(reason, wait_until_ms=wait)
        token = result.get("token")
        if isinstance(token, bool) or not isinstance(token, int) or token <= 0:
            raise SendRefused("invalid_token")
        self.last_token = int(token)
        self.tokens.append(int(token))
        return int(token)

    def refund(self, token: int) -> bool:
        try:
            refunded = bool(self.ctx.refund_attempt(int(token)))
        except Exception:
            return False
        if refunded:
            wanted = int(token)
            self.tokens = [t for t in self.tokens if t != wanted]
            if self.last_token == wanted:
                self.last_token = self.tokens[-1] if self.tokens else None
        return refunded


def _result_settlement_token(
    result: Any, gate: _CollectorSendGate | None
) -> int | None:
    token = (
        result.get("fetch_token")
        if isinstance(result, Mapping)
        else getattr(result, "fetch_token", None)
    )
    if isinstance(token, int) and not isinstance(token, bool) and token > 0:
        return int(token)
    if gate is not None and gate.last_token is not None:
        return int(gate.last_token)
    return None


def _unavailable_outcome(
    ctx: Any,
    status: str,
    result: Any,
    config: CollectorConfig,
    *,
    budget_retry: bool,
) -> WorkerFetchResult:
    if status in ("skipped_budget", "stopped_budget"):
        return WorkerFetchResult(
            outcome=WORK_OUTCOME_BUDGET_STOPPED,
            error_class="budget_stopped",
            retry_after_ms=int(
                config.budget_retry_ms if budget_retry else config.retry_delay_ms
            ),
        )
    if status in (
        "skipped_provider_wait",
        "stopped_provider_wait",
        "skipped_declaration_missing",
        "stopped_declaration_missing",
        "skipped_declaration_mismatch",
        "stopped_declaration_mismatch",
    ):
        wait_until = (
            result.get("wait_until_ms")
            if isinstance(result, Mapping)
            else getattr(result, "wait_until", None)
        )
        if isinstance(wait_until, int) and not isinstance(wait_until, bool):
            delay = max(1, int(wait_until) - _ctx_now_ms(ctx))
        else:
            delay = int(config.retry_delay_ms)
        return WorkerFetchResult(
            outcome=WORK_OUTCOME_RETRYABLE,
            error_class="provider_wait",
            retry_after_ms=delay,
        )
    if status in ("stopped_deadline", "skipped_deadline"):
        return WorkerFetchResult(
            outcome=WORK_OUTCOME_RETRYABLE,
            error_class="deadline",
            retry_after_ms=int(config.retry_delay_ms),
        )
    return WorkerFetchResult(
        outcome=WORK_OUTCOME_RETRYABLE,
        error_class=_safe_error_class(status),
        retry_after_ms=int(config.retry_delay_ms),
    )


def _positive_int_ms(value: Any) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        return int(value)
    return None


def _positive_wait_ms(value: Any, fallback: int) -> int:
    positive = _positive_int_ms(value)
    if positive is not None:
        return positive
    fallback_ms = int(fallback)
    return fallback_ms if fallback_ms > 0 else 1


def _settlement_result(
    *,
    ctx: Any,
    token: int,
    received_at_ms: int,
    settlement: WorkerSettlement,
    outcome: str,
    provider_outcome: str | None = None,
    error_class: str | None = None,
    retry_after_ms: int | None = None,
    completed_bindings: tuple[tuple[int, str], ...] | None = None,
) -> WorkerFetchResult:
    return WorkerFetchResult(
        outcome=outcome,
        settlements=(settlement,),
        provider_outcome=provider_outcome,
        error_class=error_class,
        retry_after_ms=retry_after_ms,
        fetch_token=token,
        received_at_ms=received_at_ms,
        completed_bindings=completed_bindings,
    )


def _citation_result(
    ctx: Any,
    token: int | None,
    result: Any,
    config: CollectorConfig,
    gate: _CollectorSendGate | None = None,
) -> WorkerFetchResult:
    source = getattr(result, "source_outcome", None)
    if source is None:
        status = str(getattr(result, "status", "no_outcome"))
        return _unavailable_outcome(
            ctx, status, result, config, budget_retry=True
        )
    settlement_token = _result_settlement_token(result, gate) or token
    if settlement_token is None:
        return WorkerFetchResult(
            outcome=WORK_OUTCOME_RETRYABLE,
            error_class="missing_fetch_token",
            retry_after_ms=int(config.retry_delay_ms),
        )
    token = int(settlement_token)
    received = getattr(result, "received_at_ms", None)
    if isinstance(received, bool) or not isinstance(received, int):
        received = _ctx_now_ms(ctx)
    outcome_name = str(source.outcome)
    base = ctx.item.arxiv_id
    error_class = _safe_error_class(source.reason or outcome_name)
    source_version = config.semantic_config.source_version
    if outcome_name == CITATION_ACCEPTED:
        settlement = WorkerSettlement(
            fetch_token=token,
            received_at_ms=received,
            outcome="accepted_count",
            citation_count=int(source.value) if source.value is not None else 0,
            returned_arxiv_id=source.returned_arxiv_id or base,
            source_version=source_version,
        )
        return _settlement_result(
            ctx=ctx, token=token, received_at_ms=received,
            settlement=settlement, outcome=WORK_OUTCOME_ACCEPTED,
        )
    if outcome_name == CITATION_NOT_INDEXED:
        settlement = WorkerSettlement(
            fetch_token=token,
            received_at_ms=received,
            outcome=CITATION_NOT_INDEXED,
            error_class=error_class,
        )
        return _settlement_result(
            ctx=ctx, token=token, received_at_ms=received,
            settlement=settlement, outcome=WORK_OUTCOME_NO_RECORD,
        )
    if outcome_name in PROVIDER_FAILURE_OUTCOMES:
        retry_after_positive = _positive_int_ms(source.retry_after_ms)
        if outcome_name == PROVIDER_RATE_LIMITED:
            retry_after = _positive_wait_ms(
                retry_after_positive, ctx.policy.rate_limit_pause_ms
            )
        elif outcome_name == PROVIDER_AUTH_FAILURE:
            retry_after = _positive_wait_ms(
                retry_after_positive, ctx.policy.auth_pause_ms
            )
        else:
            retry_after = retry_after_positive
        settlement = WorkerSettlement(
            fetch_token=token,
            received_at_ms=received,
            outcome=outcome_name,
            error_class=error_class,
            retry_after_ms=retry_after,
        )
        if outcome_name in (PROVIDER_AUTH_FAILURE, PROVIDER_RATE_LIMITED):
            return _settlement_result(
                ctx=ctx, token=token, received_at_ms=received,
                settlement=settlement, outcome=WORK_OUTCOME_PROVIDER_PAUSED,
                provider_outcome=outcome_name, error_class=error_class,
                retry_after_ms=retry_after,
            )
        return _settlement_result(
            ctx=ctx, token=token, received_at_ms=received,
            settlement=settlement, outcome=WORK_OUTCOME_RETRYABLE,
            error_class=error_class,
            retry_after_ms=retry_after if retry_after is not None else int(config.retry_delay_ms),
        )
    if outcome_name in CITATION_ATTEMPT_OUTCOMES:
        settlement = WorkerSettlement(
            fetch_token=token,
            received_at_ms=received,
            outcome=outcome_name,
            error_class=error_class,
        )
        return _settlement_result(
            ctx=ctx, token=token, received_at_ms=received,
            settlement=settlement, outcome=WORK_OUTCOME_RETRYABLE,
            error_class=error_class, retry_after_ms=int(config.retry_delay_ms),
        )
    return _unavailable_outcome(
        ctx, "unexpected_provider_outcome", result, config, budget_retry=True
    )


def _arxiv_attempt_outcome(status: str, error_class: Any) -> str:
    if status == "timeout":
        return "timeout"
    if status == "rejected":
        return "redirect_rejected"
    if status == "protocol_error":
        return "protocol_error"
    if status == "rate_limited":
        return PROVIDER_RATE_LIMITED
    if status == "server_error":
        return PROVIDER_SERVER_ERROR
    if status == "error":
        if str(error_class) == "http_error":
            return "network_error"
        return _safe_error_class(error_class, "network_error")
    if status in (
        "invalid_metadata", "missing_exact_entry", "invalid_identity",
        "mismatched_entry", "duplicate_entry",
    ):
        return "malformed"
    return "protocol_error"


def _arxiv_result(
    ctx: Any,
    token: int | None,
    result: Mapping[str, Any],
    config: CollectorConfig,
    gate: _CollectorSendGate | None = None,
) -> WorkerFetchResult:
    received = result.get("received_at_ms")
    if isinstance(received, bool) or not isinstance(received, int):
        received = _ctx_now_ms(ctx)
    status = str(result.get("status") or "error")
    if status in ("admission_refused", "deferred"):
        reason = str(result.get("error_class") or "send_refused")
        if reason in ("budget_stopped", "budget"):
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_BUDGET_STOPPED,
                error_class="budget_stopped",
                retry_after_ms=int(config.budget_retry_ms),
            )
        if reason in ("provider_wait", "provider_paused"):
            wait_until = result.get("wait_until_ms")
            delay = (
                max(1, int(wait_until) - _ctx_now_ms(ctx))
                if isinstance(wait_until, int)
                and not isinstance(wait_until, bool)
                else int(config.retry_delay_ms)
            )
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class="provider_wait",
                retry_after_ms=delay,
            )
        return WorkerFetchResult(
            outcome=WORK_OUTCOME_RETRYABLE,
            error_class=_safe_error_class(reason),
            retry_after_ms=int(config.retry_delay_ms),
        )
    if status == "matched":
        settlement_token = _result_settlement_token(result, gate) or token
        if settlement_token is None:
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class="missing_fetch_token",
                retry_after_ms=int(config.retry_delay_ms),
            )
        settlement_token = int(settlement_token)
        entry = result.get("entry")
        if not isinstance(entry, Mapping):
            entry = {}
        version = int(ctx.item.target_version or 0)
        returned = entry.get("returned_id") or f"{ctx.item.arxiv_id}v{version}"
        settlement = WorkerSettlement(
            fetch_token=settlement_token,
            received_at_ms=received,
            outcome="observed",
            returned_arxiv_id=str(returned),
            returned_version=version if version > 0 else None,
            comments=entry.get("comments"),
            journal_ref=entry.get("journal_ref"),
            doi=entry.get("doi"),
            summary=entry.get("evidence_summary"),
            title=entry.get("evidence_title"),
        )
        return _settlement_result(
            ctx=ctx, token=settlement_token, received_at_ms=received,
            settlement=settlement, outcome=WORK_OUTCOME_ACCEPTED,
        )
    if status in ("rate_limited", "server_error"):
        settlement_token = _result_settlement_token(result, gate) or token
        if settlement_token is None:
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class=_safe_error_class(status, "provider_error"),
                retry_after_ms=int(config.retry_delay_ms),
            )
        settlement_token = int(settlement_token)
        retry_after_positive = _positive_int_ms(result.get("retry_after_ms"))
        if status == "rate_limited":
            retry_after = _positive_wait_ms(
                retry_after_positive, config.arxiv_config.cooldown_429_ms
            )
            error_class = _safe_error_class(result.get("error_class") or PROVIDER_RATE_LIMITED, "rate_limited")
            settlement = WorkerSettlement(
                fetch_token=settlement_token,
                received_at_ms=received,
                outcome=PROVIDER_RATE_LIMITED,
                error_class=error_class,
                retry_after_ms=retry_after,
            )
            return _settlement_result(
                ctx=ctx, token=settlement_token, received_at_ms=received,
                settlement=settlement, outcome=WORK_OUTCOME_PROVIDER_PAUSED,
                provider_outcome=PROVIDER_RATE_LIMITED,
                error_class=error_class, retry_after_ms=retry_after,
            )
        error_class = _safe_error_class(result.get("error_class") or PROVIDER_SERVER_ERROR, "server_error")
        settlement = WorkerSettlement(
            fetch_token=settlement_token,
            received_at_ms=received,
            outcome=PROVIDER_SERVER_ERROR,
            error_class=error_class,
            retry_after_ms=retry_after_positive,
        )
        return _settlement_result(
            ctx=ctx, token=settlement_token, received_at_ms=received,
            settlement=settlement, outcome=WORK_OUTCOME_RETRYABLE,
            error_class=error_class,
            retry_after_ms=(
                retry_after_positive
                if retry_after_positive is not None
                else int(config.retry_delay_ms)
            ),
        )
    settlement_token = _result_settlement_token(result, gate) or token
    error_class = _safe_error_class(
        result.get("error_class") or _arxiv_attempt_outcome(status, result.get("error_class")),
        "provider_error",
    )
    attempt_outcome = _arxiv_attempt_outcome(status, result.get("error_class"))
    if settlement_token is None:
        return WorkerFetchResult(
            outcome=WORK_OUTCOME_RETRYABLE,
            error_class=error_class,
            retry_after_ms=int(config.retry_delay_ms),
        )
    settlement_token = int(settlement_token)
    settlement = WorkerSettlement(
        fetch_token=settlement_token,
        received_at_ms=received,
        outcome=attempt_outcome,
        error_class=error_class,
    )
    return _settlement_result(
        ctx=ctx, token=settlement_token, received_at_ms=received,
        settlement=settlement, outcome=WORK_OUTCOME_RETRYABLE,
        error_class=error_class, retry_after_ms=int(config.retry_delay_ms),
    )


def _repository_result(
    ctx: Any,
    token: int | None,
    result: Any,
    config: CollectorConfig,
    gate: _CollectorSendGate | None = None,
    *,
    binding: tuple[int, str] | None = None,
    has_more_bindings: bool = False,
) -> WorkerFetchResult:
    source = getattr(result, "source_outcome", None)
    if source is None:
        status = str(getattr(result, "status", "no_outcome"))
        return _unavailable_outcome(
            ctx, status, result, config, budget_retry=True
        )
    settlement_token = _result_settlement_token(result, gate) or token
    if settlement_token is None:
        return WorkerFetchResult(
            outcome=WORK_OUTCOME_RETRYABLE,
            error_class="missing_fetch_token",
            retry_after_ms=int(config.retry_delay_ms),
        )
    token = int(settlement_token)
    received = getattr(result, "received_at_ms", None)
    if isinstance(received, bool) or not isinstance(received, int):
        received = _ctx_now_ms(ctx)
    outcome_name = str(source.outcome)
    error_class = _safe_error_class(source.reason or outcome_name)
    completed = (binding,) if binding is not None else None
    if outcome_name in (REPOSITORY_ACCESSIBLE, REPOSITORY_ARCHIVED):
        facts = source.facts if isinstance(source.facts, Mapping) else {}
        settlement = WorkerSettlement(
            fetch_token=token,
            received_at_ms=received,
            outcome=outcome_name,
            returned_repo=source.returned_repo or source.canonical_repo,
            canonical_url=facts.get("canonical_url"),
            archived=facts.get("archived"),
            stars=facts.get("stars"),
            forks=facts.get("forks"),
            pushed_at=facts.get("pushed_at"),
            source_version=config.github_config.source_version,
        )
        if has_more_bindings:
            return _settlement_result(
                ctx=ctx, token=token, received_at_ms=received,
                settlement=settlement, outcome=WORK_OUTCOME_RETRYABLE,
                error_class="partial_bindings", retry_after_ms=0,
                completed_bindings=completed,
            )
        return _settlement_result(
            ctx=ctx, token=token, received_at_ms=received,
            settlement=settlement, outcome=WORK_OUTCOME_ACCEPTED,
            completed_bindings=completed,
        )
    if outcome_name == REPOSITORY_INACCESSIBLE:
        settlement = WorkerSettlement(
            fetch_token=token,
            received_at_ms=received,
            outcome=outcome_name,
            error_class=error_class,
            source_version=config.github_config.source_version,
        )
        return _settlement_result(
            ctx=ctx, token=token, received_at_ms=received,
            settlement=settlement, outcome=WORK_OUTCOME_TERMINAL,
            error_class=error_class, completed_bindings=completed,
        )
    if outcome_name in PROVIDER_FAILURE_OUTCOMES:
        retry_after_positive = _positive_int_ms(source.retry_after_ms)
        if outcome_name == PROVIDER_RATE_LIMITED:
            retry_after = _positive_wait_ms(
                retry_after_positive, ctx.policy.rate_limit_pause_ms
            )
        elif outcome_name == PROVIDER_AUTH_FAILURE:
            retry_after = _positive_wait_ms(
                retry_after_positive, ctx.policy.auth_pause_ms
            )
        else:
            retry_after = retry_after_positive
        settlement = WorkerSettlement(
            fetch_token=token,
            received_at_ms=received,
            outcome=outcome_name,
            error_class=error_class,
            retry_after_ms=retry_after,
            source_version=config.github_config.source_version,
        )
        if outcome_name in (PROVIDER_AUTH_FAILURE, PROVIDER_RATE_LIMITED):
            return _settlement_result(
                ctx=ctx, token=token, received_at_ms=received,
                settlement=settlement, outcome=WORK_OUTCOME_PROVIDER_PAUSED,
                provider_outcome=outcome_name, error_class=error_class,
                retry_after_ms=retry_after,
            )
        return _settlement_result(
            ctx=ctx, token=token, received_at_ms=received,
            settlement=settlement, outcome=WORK_OUTCOME_RETRYABLE,
            error_class=error_class,
            retry_after_ms=retry_after if retry_after is not None else int(config.retry_delay_ms),
        )
    if outcome_name in REPOSITORY_ATTEMPT_OUTCOMES:
        delay_ms = int(config.retry_delay_ms)
        settlement = WorkerSettlement(
            fetch_token=token,
            received_at_ms=received,
            outcome=outcome_name,
            error_class=error_class,
            next_retry_at=received + delay_ms,
            source_version=config.github_config.source_version,
        )
        return _settlement_result(
            ctx=ctx, token=token, received_at_ms=received,
            settlement=settlement, outcome=WORK_OUTCOME_RETRYABLE,
            error_class=error_class,
            retry_after_ms=0 if has_more_bindings else delay_ms,
        )
    return _unavailable_outcome(
        ctx, "unexpected_provider_outcome", result, config, budget_retry=True
    )


def build_collector_handlers(
    config: CollectorConfig,
    *,
    now_ms_fn: Callable[[], int] | None = None,
    transports: Mapping[str, Any] | None = None,
    arxiv_client: Any = None,
) -> dict[str, Callable[[Any], WorkerFetchResult]]:
    """Compose metadata-only acquisition adapters with worker settlement."""
    del now_ms_fn
    transports = transports or {}
    semantic_transport = transports.get(SEMANTIC_SCHOLAR_SOURCE)
    github_transport = transports.get(GITHUB_SOURCE)

    def citation_handler(ctx: Any) -> WorkerFetchResult:
        gate = _CollectorSendGate(ctx, SEMANTIC_SCHOLAR_SOURCE)
        try:
            result = fetch_semantic_scholar_citation(
                None,
                ctx.item.arxiv_id,
                now_ms=_ctx_now_ms(ctx),
                transport=semantic_transport,
                config=config.semantic_config,
                policy=ctx.policy,
                clock=ctx.current_time_ms,
                commit=False,
                deadline_mono=ctx.dispatch_deadline_mono,
                admission=gate.admit,
                refund=gate.refund,
            )
        except Exception:
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class="adapter_error",
                retry_after_ms=int(config.retry_delay_ms),
            )
        return _citation_result(ctx, None, result, config, gate)

    def arxiv_handler(ctx: Any) -> WorkerFetchResult:
        if ctx.item.target_version is None or int(ctx.item.target_version) <= 0:
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_TERMINAL,
                error_class="no_arxiv_version",
            )
        gate = _CollectorSendGate(ctx, "arxiv")

        def token_supplier_compat() -> int:
            return gate.admit(ctx.dispatch_deadline_mono)

        try:
            result = arxiv_backfill.fetch_exact_arxiv_version(
                None,
                ctx.item.arxiv_id,
                int(ctx.item.target_version),
                store_dir=ctx.store_dir,
                client=arxiv_client,
                config=config.arxiv_config,
                deadline_mono=ctx.dispatch_deadline_mono,
                clock_ms=ctx.current_time_ms,
                state_clock_ms=ctx.current_time_ms,
                token_supplier=token_supplier_compat,
                state_backend=ctx.arxiv_state_backend(),
                send_admission=gate.admit,
                refund_admission=gate.refund,
            )
        except Exception:
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class="adapter_error",
                retry_after_ms=int(config.retry_delay_ms),
            )
        return _arxiv_result(ctx, None, result, config, gate)

    def repository_handler(ctx: Any) -> WorkerFetchResult:
        item = ctx.item
        completed = set(item.completed_bindings)
        candidates = [b for b in item.bindings if b not in completed]
        if not candidates:
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_TERMINAL,
                error_class="declaration_missing",
            )
        binding = candidates[0]
        association_id, repo_key = binding
        has_more_bindings = len(candidates) > 1
        prepared = ctx.prepare_repository_target(
            int(association_id), str(repo_key)
        )
        if not isinstance(prepared, Mapping) or not prepared.get("canonical_url"):
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_TERMINAL,
                error_class="declaration_missing",
            )
        gate = _CollectorSendGate(ctx, GITHUB_SOURCE, binding=binding)
        try:
            result = fetch_github_repository(
                None,
                str(prepared["canonical_url"]),
                now_ms=_ctx_now_ms(ctx),
                association_id=int(association_id),
                transport=github_transport,
                config=config.github_config,
                policy=ctx.policy,
                clock=ctx.current_time_ms,
                monotonic=time.monotonic,
                commit=False,
                deadline_mono=ctx.dispatch_deadline_mono,
                admission=gate.admit,
                refund=gate.refund,
            )
        except Exception:
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class="adapter_error",
                retry_after_ms=int(config.retry_delay_ms),
            )
        return _repository_result(
            ctx, None, result, config, gate,
            binding=binding, has_more_bindings=has_more_bindings,
        )

    return {
        SOURCE_CITATION: citation_handler,
        SOURCE_ARXIV: arxiv_handler,
        SOURCE_REPOSITORY: repository_handler,
    }


def _run_exists(conn: sqlite3.Connection, run_id: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM schema_meta WHERE key=?",
        (f"{WORKER_NAMESPACE}:run:{run_id}:meta",),
    ).fetchone()
    return row is not None


def _allocate_fresh_run_id(
    conn: sqlite3.Connection, base: str, now_ms: int
) -> tuple[str, bool]:
    if not _run_exists(conn, base):
        return base, False
    return next_available_run_id(conn, base, now_ms), True


def _budget_exhausted_run(state: Any) -> bool:
    for item in state.items:
        if item.status == WORK_STATUS_TERMINAL:
            continue
        if item.last_outcome != WORK_OUTCOME_BUDGET_STOPPED:
            continue
        budget = state.budgets.get(item.provider)
        if budget is not None and int(budget.used) >= int(budget.limit):
            return True
    return False


def _successor_if_budget_exhausted(
    conn: sqlite3.Connection,
    config: CollectorConfig,
    run_id: str,
    *,
    family: str,
    selector_id: str,
    now_ms: int,
) -> str:
    try:
        state = inspect_worker_run(conn, run_id)
    except Exception:
        return run_id
    if not _budget_exhausted_run(state):
        return run_id
    successor = next_available_run_id(conn, config.run_id, now_ms)
    try:
        create_successor_worker_run(
            conn,
            previous_run_id=run_id,
            run_id=successor,
            now_ms=now_ms,
            lease_ms=config.lease_ms,
            retry_delay_ms=config.retry_delay_ms,
            budget_retry_ms=config.budget_retry_ms,
            budgets=config.budgets,
        )
    except Exception:
        return run_id
    record_run_family(conn, successor, family, selector_id)
    return successor


def _create_selection_target_set(
    conn: sqlite3.Connection,
    context: SelectionContext,
    selector: Mapping[str, Any],
) -> Any:
    if selector.get("mode") == "explicit":
        requests = explicit_target_set_from_selector(conn, selector)
        return create_target_set(
            conn,
            context,
            targets=requests,
            max_targets=MAX_TARGET_SET_SIZE,
        )
    raise CollectorError("displayed selection requires paging")


def _select_for_collection(
    conn: sqlite3.Connection,
    config: CollectorConfig,
    context: SelectionContext,
    *,
    targets: Sequence[Any] | None,
    paper_date: str | None,
    now_ms: int,
) -> tuple[
    dict[str, Any],
    str,
    list[str],
    str | None,
    bool,
    dict[str, Any] | None,
]:
    with write_tx(conn):
        return _select_for_collection_locked(
            conn,
            config,
            context,
            targets=targets,
            paper_date=paper_date,
            now_ms=now_ms,
        )


def _select_for_collection_locked(
    conn: sqlite3.Connection,
    config: CollectorConfig,
    context: SelectionContext,
    *,
    targets: Sequence[Any] | None,
    paper_date: str | None,
    now_ms: int,
) -> tuple[
    dict[str, Any],
    str,
    list[str],
    str | None,
    bool,
    dict[str, Any] | None,
]:
    family = config.run_id
    selection = build_family_selection(
        conn,
        family,
        targets=targets,
        paper_date=paper_date,
        now_ms=now_ms,
    )
    selector = dict(selection.selector)
    selector_id = selection.selector_id
    state = selection.state
    unfinished = family_unfinished_runs(
        conn, family=family, selector_id=selector_id
    )
    if (
        targets is None
        and paper_date is None
        and state is not None
        and (
            selector.get("mode") == "explicit"
            or selector.get("paper_date") is not None
        )
        and not unfinished
    ):
        selection = build_family_selection(
            conn,
            family,
            now_ms=now_ms,
            force_displayed=True,
        )
        selector = dict(selection.selector)
        selector_id = selection.selector_id
        state = selection.state
        unfinished = family_unfinished_runs(
            conn, family=family, selector_id=selector_id
        )
    resumed_ids: list[str] = []
    for run_state in unfinished:
        run_id = _successor_if_budget_exhausted(
            conn,
            config,
            run_state.run_id,
            family=family,
            selector_id=selector_id,
            now_ms=now_ms,
        )
        if run_id not in resumed_ids:
            resumed_ids.append(run_id)
    fresh_run_id: str | None = None
    allocated_new = False
    fresh_target_set: Any | None = None
    cursor = (
        state.get("cursor")
        if state is not None and state.get("selector_id") == selector_id
        else None
    )
    has_more = (
        bool(state.get("has_more"))
        if state is not None and state.get("selector_id") == selector_id
        else False
    )
    if selector.get("mode") == "explicit":
        if not resumed_ids:
            fresh_target_set = _create_selection_target_set(
                conn, context, selector
            )
            fresh_run_id, allocated_new = _allocate_fresh_run_id(
                conn, config.run_id, now_ms
            )
    else:
        cursor_page = cursor
        limit = MAX_TARGET_SET_SIZE
        if resumed_ids:
            limit = DEFAULT_FRESH_SHARE
        elif state is None or state.get("selector_id") != selector_id:
            cursor_page = None
            limit = MAX_TARGET_SET_SIZE
        elif not has_more and not resumed_ids:
            # With no unfinished family work, start a fresh full page so changes
            # earlier in the stable order are captured. While retries are pending,
            # continue past the last captured cursor to find newly displayed
            # records (including new dates) within the bounded fresh share.
            cursor_page = None
            limit = MAX_TARGET_SET_SIZE
        page_targets, new_cursor, new_has_more = page_displayed_targets(
            conn,
            context,
            cursor=cursor_page,
            limit=limit,
            paper_date=selector.get("paper_date"),
        )
        if resumed_ids and cursor_page is not None and not page_targets.targets:
            # Bounded wraparound: one or more unfinished runs keep the fresh
            # share active. Once the forward cursor reaches the end, restart at
            # the head so newly added higher-ranked records are not skipped.
            page_targets, new_cursor, new_has_more = page_displayed_targets(
                conn,
                context,
                cursor=None,
                limit=DEFAULT_FRESH_SHARE,
                paper_date=selector.get("paper_date"),
            )
        page_nonempty = bool(page_targets.targets)
        if not resumed_ids or page_nonempty:
            fresh_target_set = page_targets
            fresh_run_id, allocated_new = _allocate_fresh_run_id(
                conn, config.run_id, now_ms
            )
            cursor = new_cursor
            has_more = new_has_more
        else:
            cursor = new_cursor
            has_more = new_has_more
        save_selection_progress(
            conn,
            family=family,
            selector=selector,
            selector_id=selector_id,
            cursor=cursor,
            has_more=has_more,
            now_ms=now_ms,
        )
    if fresh_run_id is not None and fresh_target_set is not None:
        initialize_worker_run_from_target_set(
            conn,
            fresh_target_set,
            run_id=fresh_run_id,
            clock_ms=lambda: int(now_ms),
            lease_ms=config.lease_ms,
            retry_delay_ms=config.retry_delay_ms,
            budget_retry_ms=config.budget_retry_ms,
            budgets=config.budgets,
        )
        record_run_family(conn, fresh_run_id, family, selector_id)
    if selector.get("mode") == "explicit" and fresh_run_id is not None:
        save_selection_progress(
            conn,
            family=family,
            selector=selector,
            selector_id=selector_id,
            cursor=None,
            has_more=False,
            now_ms=now_ms,
        )
    return (
        selector,
        selector_id,
        resumed_ids,
        fresh_run_id,
        allocated_new,
        fresh_target_set,
    )


def run_quality_collection(
    conn: sqlite3.Connection,
    *,
    config: CollectorConfig | None = None,
    store_dir: str | os.PathLike[str] | None = None,
    context: SelectionContext | None = None,
    targets: Sequence[Any] | None = None,
    paper_date: str | None = None,
    transports: Mapping[str, Any] | None = None,
    arxiv_client: Any = None,
    now_ms: int | None = None,
    clock_ms: Callable[[], int] | None = None,
) -> dict[str, Any]:
    effective = config if config is not None else CollectorConfig.from_env()
    if now_ms is not None and clock_ms is not None:
        raise CollectorError("provide now_ms or clock_ms, not both")
    if clock_ms is not None and not callable(clock_ms):
        raise CollectorError("clock_ms must be callable or None")
    clock = (
        clock_ms
        if clock_ms is not None
        else (lambda: int(time.time() * 1000) if now_ms is None else int(now_ms))
    )
    start_ms = int(clock())
    resolved_store = str(get_store_dir(store_dir))
    selection = context if context is not None else resolve_selection_context()
    errors: list[str] = []
    expiry: dict[str, Any] = {"batches": 0, "dates_marked": [], "remaining_due": False}
    cleanup: dict[str, Any] = {
        "runs_deleted": [],
        "run_rows_deleted": 0,
        "expired_cache_rows_deleted": 0,
        "expired_cache_rows_expired": 0,
    }
    try:
        expiry = run_expiry_transitions(
            conn,
            start_ms,
            sweep_limit=effective.expiry_sweep_limit,
            max_batches=effective.max_expiry_batches,
        )
    except Exception as exc:
        errors.append(f"expiry_transition_failed: {exc}")
    try:
        cleanup = cleanup_collector_state(
            conn,
            start_ms,
            current_run_id=effective.run_id,
            run_ttl_ms=effective.run_ttl_ms,
            max_runs=effective.cleanup_max_runs,
            max_cache_rows=effective.cleanup_max_cache,
        )
    except Exception as exc:
        errors.append(f"cleanup_failed: {exc}")
    (
        selector,
        selector_id,
        resumed_ids,
        fresh_run_id,
        allocated_new,
        _fresh_target_set,
    ) = _select_for_collection(
        conn,
        effective,
        selection,
        targets=targets,
        paper_date=paper_date,
        now_ms=start_ms,
    )
    handlers = build_collector_handlers(
        effective,
        now_ms_fn=clock,
        transports=transports,
        arxiv_client=arxiv_client,
    )
    run_order: list[str] = []
    if fresh_run_id is not None:
        run_order.append(fresh_run_id)
    for run_id in resumed_ids:
        if run_id not in run_order:
            run_order.append(run_id)
    states: list[Any] = []
    run_results: list[Any] = []
    executed_run_ids: set[str] = set()
    remaining_claims = max(1, int(effective.max_claims))
    pass_remaining = {
        provider: int(limit) for provider, limit in effective.budgets.items()
    }
    pass_spent = {provider: 0 for provider in pass_remaining}
    for run_id in run_order:
        if remaining_claims <= 0:
            break
        before_state = inspect_worker_run(conn, run_id)
        before_used = {
            provider: int(budget.used)
            for provider, budget in before_state.budgets.items()
        }
        originals = apply_run_budget_caps(
            conn,
            run_id,
            pass_remaining,
            now_ms=start_ms,
        )
        try:
            result = run_quality_worker(
                conn,
                store_dir=resolved_store,
                handlers=handlers,
                run_id=run_id,
                clock_ms=clock,
                max_claims=remaining_claims,
            )
        finally:
            after_state = inspect_worker_run(conn, run_id)
            for provider in pass_remaining:
                if provider not in after_state.budgets:
                    continue
                spent = int(after_state.budgets[provider].used) - int(
                    before_used.get(provider, 0)
                )
                if spent > 0:
                    pass_spent[provider] = pass_spent.get(provider, 0) + spent
                    pass_remaining[provider] = max(
                        0, int(pass_remaining[provider]) - spent
                    )
            restore_run_budget_limits(
                conn,
                run_id,
                originals,
                now_ms=start_ms,
            )
        run_results.append(result)
        states.append(inspect_worker_run(conn, run_id))
        executed_run_ids.add(run_id)
        remaining_claims -= int(result.claimed_count)
    for run_id in run_order:
        if run_id in executed_run_ids:
            continue
        states.append(inspect_worker_run(conn, run_id))
    if not states:
        primary = fresh_run_id or (resumed_ids[0] if resumed_ids else effective.run_id)
        try:
            fallback_state = inspect_worker_run(conn, primary)
        except Exception as exc:
            raise CollectorError("collector produced no executable worker run") from exc
        states = [fallback_state]
    primary_run_id = fresh_run_id or (resumed_ids[0] if resumed_ids else states[0].run_id)
    end_ms = int(clock())
    providers = provider_snapshot(conn, effective, end_ms)
    pass_budgets = {
        provider: {
            "limit": int(limit),
            "used": int(pass_spent.get(provider, 0)),
            "remaining": max(0, int(limit) - int(pass_spent.get(provider, 0))),
        }
        for provider, limit in effective.budgets.items()
    }
    report = build_report(
        conn,
        states,
        run_results,
        config=effective,
        now_ms=end_ms,
        resumed_target_set=bool(resumed_ids),
        expiry=expiry,
        cleanup=cleanup,
        providers=providers,
        errors=errors,
        primary_run_id=primary_run_id,
        selector=selector,
        pass_budgets=pass_budgets,
    )
    report["target_set_count"] = sum(
        len(state.target_set.targets) for state in states
    )
    report["new_run_after_completion"] = bool(allocated_new)
    return report


def disabled_report(config: CollectorConfig) -> dict[str, Any]:
    return {
        "ok": True,
        "enabled": False,
        "run_id": config.run_id,
        "skipped": "disabled",
        "credentials": {
            "semantic_scholar_configured": bool(config.semantic_config.api_key),
            "github_configured": bool(config.github_config.token),
        },
    }


def main(argv: Sequence[str] | None = None) -> int:
    import argparse
    from storage.config import get_db_path
    from storage.db import conn as open_conn

    env_secrets: list[str] = []
    for name in ("SEMANTIC_SCHOLAR_API_KEY", "GITHUB_TOKEN"):
        raw = os.environ.get(name)
        if isinstance(raw, str):
            for value in (raw, raw.strip()):
                if value and value not in env_secrets:
                    env_secrets.append(value)
    parser = argparse.ArgumentParser(description="Run one bounded quality evidence collection")
    parser.add_argument("--once", action="store_true", help="Run one bounded collection pass")
    parser.add_argument("--enabled", action="store_true", help="Explicitly enable collection")
    parser.add_argument("--targets", nargs="+", default=None, help="Explicit bounded ID[@version] targets")
    parser.add_argument("--date", default=None, help="Displayed-record date selector")
    parser.add_argument("--run-id", default=None, help="Worker run ID or persisted target resume key")
    parser.add_argument("--max-claims", type=int, default=None, help="Bound work items claimed this pass")
    parser.add_argument("--store-dir", default=None, help="Store directory override")
    args = parser.parse_args(list(argv) if argv is not None else None)
    try:
        config = CollectorConfig.from_env(enabled=True if args.enabled else None)
        if args.run_id is not None:
            if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", args.run_id):
                raise CollectorError("invalid run id")
            config.run_id = args.run_id
        if args.max_claims is not None:
            if args.max_claims < 1 or args.max_claims > MAX_WORK_ITEMS:
                raise CollectorError("max_claims out of range")
            config.max_claims = args.max_claims
        if not config.enabled:
            print(json.dumps(disabled_report(config), sort_keys=True))
            return 0
        store_dir = args.store_dir
        database = open_conn(
            db_path=get_db_path(store_dir=store_dir), store_dir=store_dir
        )
        try:
            report = run_quality_collection(
                database,
                config=config,
                store_dir=store_dir,
                targets=args.targets,
                paper_date=args.date,
            )
        finally:
            database.close()
        print(json.dumps(report, sort_keys=True, default=str))
        return 0 if report.get("ok") is True else 1
    except (CollectorError, WorkerError, TargetSetError, ValueError) as exc:
        print(
            json.dumps(
                {
                    "ok": False,
                    "enabled": False,
                    "error": _redact(exc, tuple(env_secrets)),
                },
                sort_keys=True,
            )
        )
        return 2
    except Exception as exc:
        print(
            json.dumps(
                {
                    "ok": False,
                    "enabled": False,
                    "error": _redact(type(exc).__name__, tuple(env_secrets)),
                },
                sort_keys=True,
            )
        )
        return 2


__all__ = [
    "CollectorConfig",
    "CollectorError",
    "build_collector_handlers",
    "cleanup_collector_state",
    "disabled_report",
    "main",
    "run_expiry_transitions",
    "run_quality_collection",
]


if __name__ == "__main__":
    raise SystemExit(main())
