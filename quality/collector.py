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
from quality.worker_state import (
    MAX_WORKER_DELAY_MS,
    PROVIDER_FAILURE_OUTCOMES,
    WORKER_NAMESPACE,
    WORK_STATUS_TERMINAL,
    WORK_STATUSES,
    create_successor_worker_run,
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


def _provider_snapshot(conn: sqlite3.Connection, now_ms: int) -> dict[str, Any]:
    states: list[dict[str, Any]] = []
    waits: list[dict[str, Any]] = []
    pauses: list[dict[str, Any]] = []
    for provider in sorted(KNOWN_PROVIDERS):
        state = get_provider_state(conn, provider)
        if state is None:
            continue
        waits_until = provider_wait_until(conn, provider, now_ms)
        item = {
            "provider": provider,
            "health": state.health,
            "paused_until": state.paused_until,
            "retry_at": state.retry_at,
            "wait_until": waits_until,
            "last_attempt_at": state.last_attempt_at,
            "last_success_at": state.last_success_at,
            "last_outcome": state.last_outcome,
            "last_error_class": state.last_error_class,
        }
        states.append(item)
        if waits_until is not None:
            waits.append({"provider": provider, "until_ms": waits_until})
        if state.health == "paused" or (
            state.paused_until is not None and state.paused_until > now_ms
        ):
            pauses.append(
                {
                    "provider": provider,
                    "paused_until": state.paused_until,
                    "last_outcome": state.last_outcome,
                    "last_error_class": state.last_error_class,
                }
            )
    return {"providers": states, "waits": waits, "pauses": pauses}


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
    """Bounded cleanup of old completed worker runs and expired negative caches."""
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
            with write_tx(conn):
                count = int(
                    conn.execute(
                        "DELETE FROM schema_meta WHERE substr(key, 1, ?) = ?",
                        (len(run_prefix), run_prefix),
                    ).rowcount
                    or 0
                )
            deleted_runs.append(run_id)
            deleted_run_rows += count
    deleted_cache = 0
    if max_cache_rows > 0:
        with write_tx(conn):
            rows = conn.execute(
                """SELECT rowid FROM quality_citation_attempts
                   WHERE last_outcome=? AND no_record_until IS NOT NULL
                     AND no_record_until <= ?
                   ORDER BY no_record_until ASC, rowid ASC LIMIT ?""",
                (CITATION_NOT_INDEXED, int(now_ms), int(max_cache_rows)),
            ).fetchall()
            for row in rows:
                deleted_cache += int(
                    conn.execute(
                        "DELETE FROM quality_citation_attempts WHERE rowid=?",
                        (int(row["rowid"]),),
                    ).rowcount
                    or 0
                )
    return {
        "runs_deleted": deleted_runs,
        "run_rows_deleted": deleted_run_rows,
        "expired_cache_rows_deleted": deleted_cache,
    }


def _send_not_admitted(reason: str, config: CollectorConfig) -> WorkerFetchResult:
    return WorkerFetchResult(
        outcome=WORK_OUTCOME_RETRYABLE,
        error_class=_safe_error_class(reason, "send_not_admitted"),
        retry_after_ms=int(config.retry_delay_ms),
    )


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
) -> WorkerFetchResult:
    return WorkerFetchResult(
        outcome=outcome,
        settlements=(settlement,),
        provider_outcome=provider_outcome,
        error_class=error_class,
        retry_after_ms=retry_after_ms,
        fetch_token=token,
        received_at_ms=received_at_ms,
    )


def _citation_result(
    ctx: Any, token: int, result: Any, config: CollectorConfig
) -> WorkerFetchResult:
    source = getattr(result, "source_outcome", None)
    if source is None:
        status = getattr(result, "status", "no_outcome")
        return WorkerFetchResult(
            outcome=WORK_OUTCOME_RETRYABLE,
            error_class=_safe_error_class(status),
            retry_after_ms=int(config.retry_delay_ms),
        )
    received = getattr(result, "received_at_ms", None)
    if isinstance(received, bool) or not isinstance(received, int):
        received = int(ctx._clock())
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
        retry_after = source.retry_after_ms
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
    return WorkerFetchResult(
        outcome=WORK_OUTCOME_RETRYABLE,
        error_class="unexpected_provider_outcome",
        retry_after_ms=int(config.retry_delay_ms),
    )


def _arxiv_attempt_outcome(status: str, error_class: Any) -> str:
    if status == "timeout":
        return "timeout"
    if status == "rejected":
        return "redirect_rejected"
    if status == "protocol_error":
        return "protocol_error"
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
    ctx: Any, token: int, result: Mapping[str, Any], config: CollectorConfig
) -> WorkerFetchResult:
    received = result.get("received_at_ms")
    if isinstance(received, bool) or not isinstance(received, int):
        received = int(ctx._clock())
    status = str(result.get("status") or "error")
    if status == "matched":
        entry = result.get("entry")
        if not isinstance(entry, Mapping):
            entry = {}
        version = int(ctx.item.target_version or 0)
        returned = entry.get("returned_id") or f"{ctx.item.arxiv_id}v{version}"
        settlement = WorkerSettlement(
            fetch_token=token,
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
            ctx=ctx, token=token, received_at_ms=received,
            settlement=settlement, outcome=WORK_OUTCOME_ACCEPTED,
        )
    error_class = _safe_error_class(
        result.get("error_class") or _arxiv_attempt_outcome(status, result.get("error_class")),
        "provider_error",
    )
    attempt_outcome = _arxiv_attempt_outcome(status, result.get("error_class"))
    settlement = WorkerSettlement(
        fetch_token=token,
        received_at_ms=received,
        outcome=attempt_outcome,
        error_class=error_class,
    )
    return _settlement_result(
        ctx=ctx, token=token, received_at_ms=received,
        settlement=settlement, outcome=WORK_OUTCOME_RETRYABLE,
        error_class=error_class, retry_after_ms=int(config.retry_delay_ms),
    )


def _repository_result(
    ctx: Any, token: int, result: Any, config: CollectorConfig
) -> WorkerFetchResult:
    source = getattr(result, "source_outcome", None)
    if source is None:
        status = getattr(result, "status", "no_outcome")
        if status in ("skipped_budget", "stopped_budget"):
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_BUDGET_STOPPED,
                error_class="budget_stopped",
                retry_after_ms=int(config.budget_retry_ms),
            )
        if status in ("skipped_provider_wait", "stopped_provider_wait"):
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_PROVIDER_PAUSED,
                provider_outcome=PROVIDER_RATE_LIMITED,
                error_class="provider_wait",
                retry_after_ms=int(config.retry_delay_ms),
            )
        return WorkerFetchResult(
            outcome=WORK_OUTCOME_RETRYABLE,
            error_class=_safe_error_class(status),
            retry_after_ms=int(config.retry_delay_ms),
        )
    received = getattr(result, "received_at_ms", None)
    if isinstance(received, bool) or not isinstance(received, int):
        received = int(ctx._clock())
    outcome_name = str(source.outcome)
    error_class = _safe_error_class(source.reason or outcome_name)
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
        return _settlement_result(
            ctx=ctx, token=token, received_at_ms=received,
            settlement=settlement, outcome=WORK_OUTCOME_ACCEPTED,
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
            error_class=error_class,
        )
    if outcome_name in PROVIDER_FAILURE_OUTCOMES:
        retry_after = source.retry_after_ms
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
        settlement = WorkerSettlement(
            fetch_token=token,
            received_at_ms=received,
            outcome=outcome_name,
            error_class=error_class,
            source_version=config.github_config.source_version,
        )
        return _settlement_result(
            ctx=ctx, token=token, received_at_ms=received,
            settlement=settlement, outcome=WORK_OUTCOME_RETRYABLE,
            error_class=error_class, retry_after_ms=int(config.retry_delay_ms),
        )
    return WorkerFetchResult(
        outcome=WORK_OUTCOME_RETRYABLE,
        error_class="unexpected_provider_outcome",
        retry_after_ms=int(config.retry_delay_ms),
    )


def build_collector_handlers(
    config: CollectorConfig,
    *,
    now_ms_fn: Callable[[], int] | None = None,
    transports: Mapping[str, Any] | None = None,
    arxiv_client: Any = None,
) -> dict[str, Callable[[Any], WorkerFetchResult]]:
    """Compose the metadata-only acquisition adapters with worker settlement."""
    transports = transports or {}
    semantic_transport = transports.get(SEMANTIC_SCHOLAR_SOURCE)
    github_transport = transports.get(GITHUB_SOURCE)

    def citation_handler(ctx: Any) -> WorkerFetchResult:
        if not ctx.consume_send(provider=SEMANTIC_SCHOLAR_SOURCE):
            return _send_not_admitted("citation_send_not_admitted", config)
        token = ctx.fetch_token
        if token is None:
            return _send_not_admitted("missing_fetch_token", config)
        try:
            result = fetch_semantic_scholar_citation(
                ctx._conn,
                ctx.item.arxiv_id,
                now_ms=int(ctx._clock()),
                transport=semantic_transport,
                config=config.semantic_config,
                policy=ctx._policy,
                clock=ctx._clock,
                preauthorized_token=int(token),
                commit=False,
                deadline_mono=ctx.dispatch_deadline_mono,
            )
        except Exception:
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class="adapter_error",
                retry_after_ms=int(config.retry_delay_ms),
            )
        return _citation_result(ctx, int(token), result, config)

    def arxiv_handler(ctx: Any) -> WorkerFetchResult:
        if ctx.item.target_version is None or int(ctx.item.target_version) <= 0:
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_TERMINAL,
                error_class="no_arxiv_version",
            )
        if not ctx.consume_send(provider="arxiv"):
            return _send_not_admitted("arxiv_send_not_admitted", config)
        token = ctx.fetch_token
        if token is None:
            return _send_not_admitted("missing_fetch_token", config)

        def token_supplier() -> int:
            current = ctx.fetch_token
            return int(current) if current is not None else int(token)

        try:
            result = arxiv_backfill.fetch_exact_arxiv_version(
                ctx._conn,
                ctx.item.arxiv_id,
                int(ctx.item.target_version),
                store_dir=ctx.store_dir,
                client=arxiv_client,
                config=config.arxiv_config,
                deadline_mono=ctx.dispatch_deadline_mono,
                clock_ms=ctx._clock,
                state_clock_ms=ctx._clock,
                token_supplier=token_supplier,
            )
        except Exception:
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class="adapter_error",
                retry_after_ms=int(config.retry_delay_ms),
            )
        return _arxiv_result(ctx, int(token), result, config)

    def repository_handler(ctx: Any) -> WorkerFetchResult:
        if not ctx.consume_send(provider=GITHUB_SOURCE):
            return _send_not_admitted("repository_send_not_admitted", config)
        token = ctx.fetch_token
        grant = ctx.current_grant
        if token is None or grant is None:
            return _send_not_admitted("missing_fetch_token", config)
        try:
            result = fetch_github_repository(
                ctx._conn,
                grant.repo_key,
                now_ms=int(ctx._clock()),
                association_id=int(grant.association_id)
                if grant.association_id is not None
                else None,
                transport=github_transport,
                config=config.github_config,
                policy=ctx._policy,
                clock=ctx._clock,
                monotonic=time.monotonic,
                preauthorized_token=int(token),
                commit=False,
                deadline_mono=ctx.dispatch_deadline_mono,
            )
        except Exception:
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class="adapter_error",
                retry_after_ms=int(config.retry_delay_ms),
            )
        return _repository_result(ctx, int(token), result, config)

    return {
        SOURCE_CITATION: citation_handler,
        SOURCE_ARXIV: arxiv_handler,
        SOURCE_REPOSITORY: repository_handler,
    }


def _run_resumable(state: Any) -> bool:
    if state.retired or state.successor_run_id is not None:
        return False
    return any(item.status != WORK_STATUS_TERMINAL for item in state.items)


def _run_id_exists(conn: sqlite3.Connection, run_id: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM schema_meta WHERE key=?",
        (f"{WORKER_NAMESPACE}:run:{run_id}:meta",),
    ).fetchone()
    return row is not None


def _next_available_run_id(
    conn: sqlite3.Connection, base: str, now_ms: int
) -> str:
    stamp = max(0, int(now_ms))
    root = base if len(base) <= 100 else base[:100]
    for suffix in range(1000):
        candidate = f"{root}-{stamp}" if suffix == 0 else f"{root}-{stamp}-{suffix}"
        if not _run_id_exists(conn, candidate):
            return candidate
    raise CollectorError("unable to allocate a unique worker run id")


def _run_in_family(run_id: str, family: str) -> bool:
    return run_id == family or run_id.startswith(family + "-")


def _incomplete_matching_run(
    conn: sqlite3.Connection, target_set: Any, *, family: str | None = None
) -> str | None:
    prefix = f"{WORKER_NAMESPACE}:run:"
    rows = conn.execute(
        """SELECT key, value FROM schema_meta
           WHERE substr(key, 1, ?) = ? AND key LIKE '%:meta'""",
        (len(prefix), prefix),
    ).fetchall()
    candidates: list[tuple[int, str]] = []
    for row in rows:
        key = str(row["key"])
        run_id = key[len(prefix) : -len(":meta")]
        if not run_id or (family is not None and not _run_in_family(run_id, family)):
            continue
        updated = 0
        try:
            meta = json.loads(str(row["value"]))
            if isinstance(meta, Mapping):
                raw_updated = meta.get("updated_at_ms", meta.get("created_at_ms", 0))
                if isinstance(raw_updated, int) and not isinstance(raw_updated, bool):
                    updated = raw_updated
        except Exception:
            pass
        candidates.append((updated, run_id))
    candidates.sort(reverse=True)
    for _updated, run_id in candidates:
        try:
            state = inspect_worker_run(conn, run_id)
        except Exception:
            continue
        if state.target_set != target_set:
            continue
        if _run_resumable(state):
            return run_id
    return None


def _run_for_new_target_set(
    conn: sqlite3.Connection,
    config: CollectorConfig,
    target_set: Any,
    now_ms: int,
) -> tuple[str, bool]:
    """Return (run_id, allocated_new_id) for a newly persisted target set."""
    matching = _incomplete_matching_run(
        conn, target_set, family=config.run_id
    )
    if matching is not None:
        run_id = _successor_if_budget_exhausted(
            conn, config, matching, now_ms
        )
        return run_id, run_id != config.run_id
    if not _run_id_exists(conn, config.run_id):
        return config.run_id, False
    return _next_available_run_id(conn, config.run_id, now_ms), True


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
    now_ms: int,
) -> str:
    try:
        state = inspect_worker_run(conn, run_id)
    except Exception:
        return run_id
    if not _budget_exhausted_run(state):
        return run_id
    successor = _next_available_run_id(conn, config.run_id, now_ms)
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
    return successor


def _select_target_set(
    conn: sqlite3.Connection,
    config: CollectorConfig,
    context: SelectionContext,
    *,
    targets: Sequence[Any] | None,
    paper_date: str | None,
    now_ms: int,
) -> tuple[Any, bool, str, bool]:
    """Return (target_set, resumed, run_id, new_run_required)."""
    if targets is not None or paper_date is not None:
        created = create_target_set(
            conn,
            context,
            targets=targets,
            paper_date=paper_date,
            max_targets=MAX_TARGET_SET_SIZE,
        )
        run_id, _allocated = _run_for_new_target_set(
            conn, config, created, now_ms
        )
        return created, False, run_id, False
    persisted = load_target_set(conn)
    if persisted is not None:
        matching = _incomplete_matching_run(
            conn, persisted, family=config.run_id
        )
        if matching is not None:
            run_id = _successor_if_budget_exhausted(
                conn, config, matching, now_ms
            )
            return persisted, True, run_id, False
        if not _run_id_exists(conn, config.run_id):
            # A different configured run id can start a fresh worker run over
            # the persisted target selection.
            return persisted, True, config.run_id, False
        # The persisted selection has finished. Re-select displayed records
        # under a new run id so scheduled collection never reuses completed
        # terminal work and cannot wedge on an empty target set.
        fresh = create_target_set(
            conn,
            context,
            max_targets=MAX_TARGET_SET_SIZE,
        )
        run_id, allocated = _run_for_new_target_set(
            conn, config, fresh, now_ms
        )
        return fresh, False, run_id, allocated
    created = create_target_set(
        conn,
        context,
        max_targets=MAX_TARGET_SET_SIZE,
    )
    run_id, _allocated = _run_for_new_target_set(
        conn, config, created, now_ms
    )
    return created, False, run_id, False


def _build_report(
    state: Any,
    *,
    config: CollectorConfig,
    now_ms: int,
    resumed_target_set: bool,
    expiry: Mapping[str, Any],
    cleanup: Mapping[str, Any],
    providers: Mapping[str, Any],
    run_result: Any,
    errors: Sequence[str],
) -> dict[str, Any]:
    targets: list[dict[str, Any]] = []
    by_position: dict[int, list[Any]] = {}
    for item in state.items:
        by_position.setdefault(int(item.target_position), []).append(item)
    for target in state.target_set.targets:
        jobs = sorted(by_position.get(int(target.position), []), key=lambda i: i.work_id)
        targets.append(
            {
                "position": int(target.position),
                "arxiv_id": target.arxiv_id,
                "source": target.source,
                "requested_version": target.requested_version,
                "displayed_version": target.displayed_version,
                "arxiv_version": target.arxiv_version,
                "outcome": target.outcome,
                "reason": target.reason,
                "paper_scoped": target.paper_scoped,
                "version_scoped": target.version_scoped,
                "job_kinds": list(target.job_kinds),
                "jobs": [
                    {
                        "work_id": item.work_id,
                        "source": item.source,
                        "provider": item.provider,
                        "status": item.status,
                        "last_outcome": item.last_outcome,
                        "error_class": item.error_class,
                        "attempt_count": int(item.attempt_count),
                        "next_retry_at": item.next_retry_at,
                        "lease_expires_at_ms": item.lease_expires_at_ms,
                    }
                    for item in jobs
                ],
            }
        )
    status_counts = {
        status: sum(1 for item in state.items if item.status == status)
        for status in sorted(WORK_STATUSES)
    }
    outcome_counts: dict[str, int] = {}
    for item in state.items:
        if item.last_outcome is not None:
            outcome_counts[item.last_outcome] = outcome_counts.get(item.last_outcome, 0) + 1
    terminal = status_counts.get(WORK_STATUS_TERMINAL, 0)
    total = len(state.items)
    retry_times = [
        int(item.next_retry_at)
        for item in state.items
        if item.next_retry_at is not None
    ]
    budgets = {
        provider: {
            "limit": int(budget.limit),
            "used": int(budget.used),
            "remaining": max(0, int(budget.limit) - int(budget.used)),
        }
        for provider, budget in sorted(state.budgets.items())
    }
    backlog = {
        "work_count": total,
        "status_counts": status_counts,
        "outcome_counts": dict(sorted(outcome_counts.items())),
        "next_retry_at": min(retry_times) if retry_times else None,
        "earliest_retry_at_ms": state.earliest_retry_at_ms,
        "remaining_items": max(0, total - terminal),
        "budgets": budgets,
    }
    stale_coverage = {
        "targets": len(targets),
        "work_items": total,
        "terminal_items": terminal,
        "incomplete_items": max(0, total - terminal),
        "pending_or_retry_items": sum(
            count
            for status, count in status_counts.items()
            if status != WORK_STATUS_TERMINAL
        ),
        "coverage_ratio": (terminal / total) if total else 1.0,
        "run_retired": bool(state.retired),
    }
    return {
        "ok": True,
        "enabled": bool(config.enabled),
        "run_id": config.run_id,
        "now_ms": int(now_ms),
        "resumed_target_set": bool(resumed_target_set),
        "target_mode": state.target_set.mode,
        "targets": targets,
        "backlog": backlog,
        "stale_coverage": stale_coverage,
        "provider_states": list(providers.get("providers", [])),
        "waits": list(providers.get("waits", [])),
        "provider_pauses": list(providers.get("pauses", [])),
        "expiry": dict(expiry),
        "cleanup": dict(cleanup),
        "run": {
            "claimed_count": int(getattr(run_result, "claimed_count", 0)),
            "settled_count": int(getattr(run_result, "settled_count", 0)),
            "discarded_count": int(getattr(run_result, "discarded_count", 0)),
        },
        "errors": [_redact(error, config._secrets) for error in errors],
        "credentials": {
            "semantic_scholar_configured": bool(config.semantic_config.api_key),
            "github_configured": bool(config.github_config.token),
        },
    }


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
    target_set, resumed, run_id, new_run = _select_target_set(
        conn,
        effective,
        selection,
        targets=targets,
        paper_date=paper_date,
        now_ms=start_ms,
    )
    if run_id != effective.run_id:
        effective = CollectorConfig(
            enabled=effective.enabled,
            run_id=run_id,
            lease_ms=effective.lease_ms,
            retry_delay_ms=effective.retry_delay_ms,
            budget_retry_ms=effective.budget_retry_ms,
            max_claims=effective.max_claims,
            citation_budget=effective.citation_budget,
            arxiv_budget=effective.arxiv_budget,
            repository_budget=effective.repository_budget,
            run_ttl_ms=effective.run_ttl_ms,
            cleanup_max_runs=effective.cleanup_max_runs,
            cleanup_max_cache=effective.cleanup_max_cache,
            expiry_sweep_limit=effective.expiry_sweep_limit,
            max_expiry_batches=effective.max_expiry_batches,
            semantic_config=effective.semantic_config,
            github_config=effective.github_config,
            arxiv_config=effective.arxiv_config,
            _secrets=effective._secrets,
        )
    initialize_worker_run(
        conn,
        run_id=effective.run_id,
        clock_ms=clock,
        lease_ms=effective.lease_ms,
        retry_delay_ms=effective.retry_delay_ms,
        budget_retry_ms=effective.budget_retry_ms,
        budgets=effective.budgets,
    )
    handlers = build_collector_handlers(
        effective,
        now_ms_fn=clock,
        transports=transports,
        arxiv_client=arxiv_client,
    )
    run_result = run_quality_worker(
        conn,
        store_dir=resolved_store,
        handlers=handlers,
        run_id=effective.run_id,
        clock_ms=clock,
        max_claims=int(effective.max_claims),
    )
    state = inspect_worker_run(conn, effective.run_id)
    end_ms = int(clock())
    providers = _provider_snapshot(conn, end_ms)
    report = _build_report(
        state,
        config=effective,
        now_ms=end_ms,
        resumed_target_set=resumed,
        expiry=expiry,
        cleanup=cleanup,
        providers=providers,
        run_result=run_result,
        errors=errors,
    )
    report["target_set_count"] = len(target_set.targets)
    report["new_run_after_completion"] = bool(new_run)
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
        return 0
    except (CollectorError, WorkerError, TargetSetError, ValueError) as exc:
        print(
            json.dumps(
                {
                    "ok": False,
                    "enabled": False,
                    "error": _redact(exc, ()),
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
                    "error": _redact(type(exc).__name__, ()),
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
