"""Locked Consumer runtime entry point (--once) with account-session and heartbeat gating."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sqlite3
import sys
import time
import uuid
from collections import deque
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Callable, Sequence

from ai.llm import (
    AccountCooldownError,
    CodexAccountSession,
    CodexConfig,
    CodexConfigError,
    CodexError,
    MarkerParseError,
    PreSpawnAbortError,
    PreSpawnRuntimeDeadlineError,
    QuotaPausedError,
    RateLimitedError,
    build_analysis_prompt,
    codex_session,
    compute_analysis_input_hash,
    load_codex_config,
    parse_analysis_markers,
    validate_startup_profile_and_focus,
)
from consumer.config import ConsumerConfig, ConsumerConfigError, load_consumer_config
from consumer.heartbeat import LeaseHeartbeat
from consumer.queue import (
    AttemptJournalAbortError,
    ClaimedJob,
    abort_unlaunched_attempts_and_release_jobs,
    await_inflight_account_handoffs,
    claim_jobs,
    close_batch_split_attempts,
    complete_job,
    compute_exponential_backoff_ms,
    fail_job,
    finalize_consumer_run_exit,
    prepare_consumer_startup,
    record_account_connectivity_observation,
    record_and_finalize_account_error,
    record_consumer_attempts,
    recover_pending_account_outcomes,
    release_unstarted_sibling_jobs,
    report_queue_claimability,
)
from consumer.scheduler import schedule_consumer_from_state
from publisher.publisher import drain_dirty_from_db
from storage.config import (
    DEFAULT_PROMPT_VERSION,
    ConfigError,
    get_db_path,
    get_store_dir,
)
from storage.db import conn as db_conn, write_tx
from storage.locks import LockAcquisitionError, file_lock, is_lock_held
from storage.migrate import initialize_database

logger = logging.getLogger(__name__)

MAX_BATCH_SPLIT_DEPTH = 3
_BATCH_SPLIT_CLASSES = frozenset({"batch_context_limit", "batch_output_limit"})
_IMMEDIATE_PAPER_FAIL_CLASSES = frozenset(
    {"paper_context_limit", "paper_output_limit", "invalid_input"}
)


def _default_now_ms() -> int:
    return int(time.time() * 1000)


class ConsumerRuntimeError(RuntimeError):
    """Raised when Consumer runtime encounters an unrecoverable configuration or driver gap."""


ConsumerAccountSession = CodexAccountSession


@dataclass(frozen=True)
class JobSuccessOutput:
    job_id: int
    input_hash: str
    prompt_version: str
    decision: str
    relevance: int | None
    payload_json: str
    attempt_id: int | None = None


@dataclass(frozen=True)
class JobFailureOutput:
    job_id: int
    error_class: str
    last_error: str
    next_retry_at: int | None = None
    retry_delay_ms: int | None = None
    connectivity_proved: bool | None = None


@dataclass
class ConsumerReport:
    run_id: str = ""
    status: str = "completed"
    claimed: int = 0
    batches_run: int = 0
    batches_lost: int = 0
    jobs_succeeded: int = 0
    jobs_retried: int = 0
    jobs_failed: int = 0
    jobs_superseded: int = 0
    jobs_fenced: int = 0
    held: int = 0
    claimable: int = 0
    held_reasons: dict[str, int] = field(default_factory=dict)
    cooldown_resume_at: int | None = None
    errors: list[str] = field(default_factory=list)


def claim_jobs_in_session(
    c: sqlite3.Connection,
    *,
    session: ConsumerAccountSession,
    current_profile: str,
    worker_id: str,
    run_id: str,
    run_max_job_id: int,
    lease_seconds: int,
    now_ms: int,
    limit: int,
    authorization_enforcement: bool = False,
    active_registry_snapshot_id: str | None = None,
    registry: Any = None,
    registry_path: str | os.PathLike[str] | None = None,
    now_ms_fn: Callable[[], int] | None = None,
) -> list[ClaimedJob]:
    """Enforce that claim_jobs() only executes inside a verified active account session."""
    if not getattr(session, "is_active", False):
        raise ConsumerRuntimeError(
            "claim_jobs_in_session() requires an active, cooldown-checked ConsumerAccountSession"
        )
    return claim_jobs(
        c,
        current_profile=current_profile,
        worker_id=worker_id,
        run_id=run_id,
        run_max_job_id=run_max_job_id,
        lease_seconds=lease_seconds,
        now_ms=now_ms,
        limit=limit,
        authorization_enforcement=authorization_enforcement,
        active_registry_snapshot_id=active_registry_snapshot_id,
        registry=registry,
        registry_path=registry_path,
        now_ms_fn=now_ms_fn,
    )


def _release_unstarted_claim(
    c: sqlite3.Connection, jobs: Sequence[ClaimedJob]
) -> None:
    if not jobs:
        return
    with write_tx(c):
        for j in jobs:
            c.execute(
                """UPDATE analysis_jobs
                   SET status = 'PENDING',
                       attempt_count = MAX(attempt_count - 1, 0),
                       worker_id = NULL,
                       lease_until = NULL,
                       lease_token = lease_token + 1
                   WHERE job_id = ?
                     AND status = 'PROCESSING'
                     AND worker_id = ?
                     AND lease_token = ?""",
                (j.job_id, j.worker_id, j.lease_token),
            )


def _rollback_batch_on_account_error(
    c: sqlite3.Connection,
    *,
    jobs: Sequence[ClaimedJob],
    uncalled_siblings: Sequence[ClaimedJob] = (),
    attempt_map: dict[int, int],
    batch_id: str | None = None,
    exc: CodexError,
    now_ms: int,
    store_dir: str | os.PathLike[str] | None = None,
    call_seq: int | None = None,
) -> tuple[str, int]:
    """Resolve and persist account-level outcome (with confined intake fallback), apply cooldowns, and roll back jobs."""
    max_att = max((j.attempt_count for j in jobs), default=1)
    att_ids = [attempt_map[j.job_id] for j in jobs if j.job_id in attempt_map]
    return record_and_finalize_account_error(
        c,
        error_class=exc.error_class,
        last_error=str(exc)[:500],
        attempt_ids=att_ids,
        jobs=jobs,
        uncalled_siblings=uncalled_siblings,
        batch_id=batch_id,
        retry_after_raw=exc.retry_after_raw,
        connectivity_proved=exc.connectivity_proved,
        attempt_count=max_att,
        now_ms=now_ms,
        schedule_source="consumer",
        store_dir=store_dir,
        call_seq=call_seq,
        allow_finalize_db_fallback=True,
    )


def _prepare_batch_inputs(
    c: sqlite3.Connection,
    jobs: Sequence[ClaimedJob],
    *,
    focus_hash: str,
    prompt_version: str,
) -> tuple[list[ClaimedJob], list[tuple[ClaimedJob, str]], dict[int, tuple[str, str, str]]]:
    """Validate SQLite title/summary per paper before recording attempts or launching Codex."""
    valid_jobs: list[ClaimedJob] = []
    invalid_items: list[tuple[ClaimedJob, str]] = []
    prepared_by_job_id: dict[int, tuple[str, str, str]] = {}

    for j in jobs:
        row = c.execute(
            "SELECT title, summary FROM paper_versions WHERE arxiv_id = ? AND version = ?",
            (j.arxiv_id, j.version),
        ).fetchone()
        if row is None:
            invalid_items.append(
                (j, f"Missing paper_versions row for {j.arxiv_id} v{j.version}")
            )
            continue
        title = str(row["title"] or "").strip()
        summary = str(row["summary"] or "").strip()
        if not title or not summary:
            invalid_items.append(
                (j, f"Missing required title or summary for {j.arxiv_id} v{j.version}")
            )
            continue
        ih = compute_analysis_input_hash(
            title=title,
            summary=summary,
            research_focus_hash=focus_hash,
            prompt_version=prompt_version,
        )
        valid_jobs.append(j)
        prepared_by_job_id[j.job_id] = (title, summary, ih)

    return valid_jobs, invalid_items, prepared_by_job_id


def _outputs_proved_connectivity(
    outputs: Sequence[JobSuccessOutput | JobFailureOutput],
) -> bool:
    for item in outputs:
        if isinstance(item, JobSuccessOutput):
            return True
        if isinstance(item, JobFailureOutput):
            if item.connectivity_proved is True:
                return True
            if item.connectivity_proved is None and item.error_class in (
                "paper_context_limit",
                "paper_output_limit",
                "network_post_send",
                "json",
            ):
                return True
    return False


def _make_default_codex_runner(
    c: sqlite3.Connection,
    *,
    codex_cfg: CodexConfig,
    focus_text: str,
    focus_hash: str,
    prompt_version: str,
    store_dir: Path | None = None,
    prepared_by_job_id: dict[int, tuple[str, str, str]] | None = None,
    runtime_budget_exceeded_fn: Callable[[], bool] | None = None,
    runtime_deadline_mono: float | None = None,
    runtime_mono_fn: Callable[[], float] = time.monotonic,
) -> Callable[[Sequence[ClaimedJob], LeaseHeartbeat], Sequence[JobSuccessOutput | JobFailureOutput]]:
    ctx_state: dict[str, Any] = {
        "session": None,
        "batch_id": None,
        "attempt_ids": (),
        "runtime_budget_exceeded_fn": runtime_budget_exceeded_fn,
        "runtime_deadline_mono": runtime_deadline_mono,
        "runtime_mono_fn": runtime_mono_fn,
        "on_spawn": None,
    }

    def _bind_context(
        *,
        session: CodexAccountSession | None,
        batch_id: str,
        attempt_ids: Sequence[int],
        runtime_deadline_fn: Callable[[], bool] | None = None,
        deadline_mono: float | None = None,
        mono_fn: Callable[[], float] | None = None,
        on_spawn_fn: Callable[[], None] | None = None,
    ) -> None:
        ctx_state["session"] = session
        ctx_state["batch_id"] = batch_id
        ctx_state["attempt_ids"] = tuple(int(a) for a in attempt_ids)
        if runtime_deadline_fn is not None:
            ctx_state["runtime_budget_exceeded_fn"] = runtime_deadline_fn
        if deadline_mono is not None:
            ctx_state["runtime_deadline_mono"] = deadline_mono
        if mono_fn is not None:
            ctx_state["runtime_mono_fn"] = mono_fn
        ctx_state["on_spawn"] = on_spawn_fn

    def _runner(
        jobs: Sequence[ClaimedJob], hb: LeaseHeartbeat
    ) -> Sequence[JobSuccessOutput | JobFailureOutput]:
        paper_inputs: list[dict[str, str]] = []
        input_hashes: dict[int, str] = {}
        for j in jobs:
            cached = prepared_by_job_id.get(j.job_id) if prepared_by_job_id is not None else None
            if cached is not None:
                title, summary, ih = cached
            else:
                row = c.execute(
                    "SELECT title, summary FROM paper_versions WHERE arxiv_id = ? AND version = ?",
                    (j.arxiv_id, j.version),
                ).fetchone()
                if row is None:
                    return [
                        JobFailureOutput(
                            job_id=job.job_id,
                            error_class="invalid_input",
                            last_error=f"Missing paper_versions row for {j.arxiv_id} v{j.version}",
                        )
                        for job in jobs
                    ]
                title = str(row["title"] or "").strip()
                summary = str(row["summary"] or "").strip()
                if not title or not summary:
                    return [
                        JobFailureOutput(
                            job_id=job.job_id,
                            error_class="invalid_input",
                            last_error=f"Missing title or summary for {j.arxiv_id} v{j.version}",
                        )
                        for job in jobs
                    ]
                ih = compute_analysis_input_hash(
                    title=title,
                    summary=summary,
                    research_focus_hash=focus_hash,
                    prompt_version=prompt_version,
                )
            paper_inputs.append({"title": title, "summary": summary})
            input_hashes[j.job_id] = ih

        prompt = build_analysis_prompt(paper_inputs, focus_text=focus_text)
        active_session: CodexAccountSession | None = ctx_state.get("session")
        active_batch_id: str | None = ctx_state.get("batch_id")
        active_att_ids: tuple[int, ...] = tuple(ctx_state.get("attempt_ids") or ())
        try:
            if active_session is None or not active_session.is_active:
                raise ConsumerRuntimeError(
                    "Default codex runner requires an active CodexAccountSession"
                )
            if not active_att_ids:
                raise ConsumerRuntimeError(
                    "Default codex runner requires committed pre-launch attempt_ids"
                )
            mono_fn = ctx_state.get("runtime_mono_fn", time.monotonic)
            call_timeout = float(codex_cfg.timeout_seconds)
            spawn_deadline_mono: float | None = None

            def _record_spawn() -> None:
                nonlocal spawn_deadline_mono
                spawn_deadline_mono = float(mono_fn()) + call_timeout + 1.0
                on_spawn = ctx_state.get("on_spawn")
                if on_spawn is not None:
                    on_spawn()

            def _post_call_deadline() -> float:
                if spawn_deadline_mono is not None:
                    return spawn_deadline_mono
                return float(mono_fn()) + call_timeout + 1.0

            raw_text = active_session.run(
                prompt,
                config=codex_cfg,
                heartbeat=hb,
                item_count=len(jobs),
                save_response_prefix=(active_batch_id or f"cons-{jobs[0].job_id}"),
                attempt_ids=active_att_ids,
                expected_batch_id=active_batch_id,
                expected_source="consumer",
                expected_jobs=jobs,
                pre_spawn_deadline_mono=ctx_state.get("runtime_deadline_mono"),
                post_call_deadline_fn=_post_call_deadline,
                runtime_deadline_exceeded_fn=ctx_state.get("runtime_budget_exceeded_fn"),
                runtime_mono_fn=mono_fn,
                on_spawn=_record_spawn,
            )
            parsed = parse_analysis_markers(raw_text, expected_count=len(jobs))
        except CodexError as exc:
            if (
                exc.error_class == "heartbeat_lost"
                or exc.account_level
                or exc.error_class in _BATCH_SPLIT_CLASSES
            ):
                raise
            return [
                JobFailureOutput(
                    job_id=j.job_id,
                    error_class=exc.error_class,
                    last_error=str(exc)[:500],
                    connectivity_proved=exc.connectivity_proved,
                )
                for j in jobs
            ]
        except MarkerParseError as exc:
            return [
                JobFailureOutput(
                    job_id=j.job_id,
                    error_class="json",
                    last_error=str(exc)[:500],
                    connectivity_proved=True,
                )
                for j in jobs
            ]

        return [
            JobSuccessOutput(
                job_id=j.job_id,
                input_hash=input_hashes[j.job_id],
                prompt_version=prompt_version,
                decision=item.decision,
                relevance=item.relevance,
                payload_json=item.to_payload_json(),
            )
            for j, item in zip(jobs, parsed)
        ]

    _runner.bind_attempt_context = _bind_context  # type: ignore[attr-defined]
    return _runner


def _execute_subcall_in_session(
    c: sqlite3.Connection,
    *,
    session: CodexAccountSession,
    sub_jobs: list[ClaimedJob],
    depth: int,
    sub_queue: deque[tuple[list[ClaimedJob], int]],
    active_lease_jobs: Sequence[ClaimedJob],
    eff_runner: Callable[[Sequence[ClaimedJob], LeaseHeartbeat], Sequence[JobSuccessOutput | JobFailureOutput]],
    resolved_db_path: Path,
    resolved_store_dir: Path,
    effective_worker: str,
    cfg: ConsumerConfig,
    report: ConsumerReport,
    now_ms_fn: Callable[[], int],
    runtime_budget_exceeded_fn: Callable[[], bool] | None = None,
    runtime_deadline_mono: float | None = None,
    runtime_mono_fn: Callable[[], float] = time.monotonic,
    account_fallback_out: list[int] | None = None,
    account_fallback_at_out: list[int] | None = None,
) -> tuple[Sequence[JobSuccessOutput | JobFailureOutput] | None, dict[int, int], LeaseHeartbeat | None, Exception | None, bool]:
    """Execute one sub-batch call inside an active codex-account.lock session."""
    hb = LeaseHeartbeat(
        db_path=resolved_db_path,
        store_dir=resolved_store_dir,
        jobs=active_lease_jobs,
        worker_id=effective_worker,
        lease_seconds=cfg.job_lease_seconds,
        heartbeat_seconds=cfg.lease_heartbeat_seconds,
        safety_margin_seconds=cfg.heartbeat_safety_margin_seconds,
        busy_retry_seconds=cfg.heartbeat_busy_retry_seconds,
        now_ms_fn=now_ms_fn,
    )

    def _lost_result(
        att_map: dict[int, int],
    ) -> tuple[None, dict[int, int], LeaseHeartbeat, None, bool]:
        report.batches_lost += 1
        report.status = "heartbeat_lost"
        return None, att_map, hb, None, True

    if not hb.renew_once() or hb.heartbeat_lost:
        abort_unlaunched_attempts_and_release_jobs(
            c,
            attempt_ids=(),
            jobs=active_lease_jobs,
            error_class="heartbeat_lost",
            reason=hb.lost_reason or "Lease renewal failed before attempt journal write",
            now_ms=int(now_ms_fn()),
            store_dir=resolved_store_dir,
        )
        return _lost_result({})

    batch_id = f"batch-{int(now_ms_fn())}-{uuid.uuid4().hex[:8]}"
    try:
        attempt_map = record_consumer_attempts(
            c,
            jobs=sub_jobs,
            batch_id=batch_id,
            now_ms_fn=now_ms_fn,
            fenced_jobs=active_lease_jobs,
            safety_deadline_ms=hb.safety_deadline_ms,
            busy_retry_seconds=cfg.heartbeat_busy_retry_seconds,
            session_token=session.session_token,
            deadline_mono=runtime_deadline_mono,
            mono_fn=runtime_mono_fn,
        )
    except (AttemptJournalAbortError, sqlite3.DatabaseError) as exc:
        if runtime_budget_exceeded_fn is not None and runtime_budget_exceeded_fn():
            sub_queue.clear()
            abort_unlaunched_attempts_and_release_jobs(
                c,
                attempt_ids=(),
                jobs=active_lease_jobs,
                error_class="runtime_budget_exceeded",
                reason=str(exc),
                now_ms=int(now_ms_fn()),
                store_dir=resolved_store_dir,
            )
            return None, {}, hb, None, True
        hb.mark_lost(str(exc))
        abort_unlaunched_attempts_and_release_jobs(
            c,
            attempt_ids=(),
            jobs=active_lease_jobs,
            error_class="heartbeat_lost",
            reason=str(exc),
            now_ms=int(now_ms_fn()),
            store_dir=resolved_store_dir,
        )
        return _lost_result({})

    launch_counted = {"done": False}

    def _on_spawn() -> None:
        if not launch_counted["done"]:
            launch_counted["done"] = True
            report.batches_run += 1

    hb.set_pre_launch_context(
        batch_id=batch_id,
        attempt_map=attempt_map,
        jobs=active_lease_jobs,
    )
    has_bound_ctx = hasattr(eff_runner, "bind_attempt_context")
    if has_bound_ctx:
        eff_runner.bind_attempt_context(  # type: ignore[attr-defined]
            session=session,
            batch_id=batch_id,
            attempt_ids=list(attempt_map.values()),
            runtime_deadline_fn=runtime_budget_exceeded_fn,
            deadline_mono=runtime_deadline_mono,
            mono_fn=runtime_mono_fn,
            on_spawn_fn=_on_spawn,
        )

    with hb:
        if hb.heartbeat_lost or not hb.check_safety_deadline():
            abort_unlaunched_attempts_and_release_jobs(
                c,
                attempt_ids=list(attempt_map.values()),
                jobs=active_lease_jobs,
                error_class="heartbeat_lost",
                reason=hb.lost_reason or "Lease safety deadline expired before runner launch",
                now_ms=int(now_ms_fn()),
                store_dir=resolved_store_dir,
                batch_id=batch_id,
                attempt_map=attempt_map,
            )
            return _lost_result(attempt_map)
        if runtime_budget_exceeded_fn is not None and runtime_budget_exceeded_fn():
            sub_queue.clear()
            abort_unlaunched_attempts_and_release_jobs(
                c,
                attempt_ids=list(attempt_map.values()),
                jobs=active_lease_jobs,
                error_class="runtime_budget_exceeded",
                reason="Runtime budget exceeded before Codex launch",
                now_ms=int(now_ms_fn()),
                store_dir=resolved_store_dir,
                batch_id=batch_id,
                attempt_map=attempt_map,
            )
            return None, attempt_map, hb, None, True
        if not has_bound_ctx:
            _on_spawn()
        try:
            raw_outputs = eff_runner(sub_jobs, hb)
            # Persist and apply connectivity proof strictly in call order while holding account lock.
            proved = _outputs_proved_connectivity(raw_outputs)
            record_account_connectivity_observation(
                c,
                batch_id=batch_id,
                connectivity_proved=proved,
                now_ms=int(now_ms_fn()),
            )
            if hb.heartbeat_lost:
                return _lost_result(attempt_map)
            enriched = [
                replace(item, attempt_id=attempt_map[item.job_id])
                if isinstance(item, JobSuccessOutput) and item.attempt_id is None and item.job_id in attempt_map
                else item
                for item in raw_outputs
            ]
            return enriched, attempt_map, hb, None, False
        except PreSpawnAbortError as exc:
            if launch_counted["done"]:
                report.batches_run = max(0, report.batches_run - 1)
            sub_queue.clear()
            abort_unlaunched_attempts_and_release_jobs(
                c,
                attempt_ids=list(attempt_map.values()),
                jobs=active_lease_jobs,
                error_class=exc.error_class,
                reason=str(exc) or "Pre-launch gate blocked Codex launch",
                now_ms=int(now_ms_fn()),
                store_dir=resolved_store_dir,
                batch_id=batch_id,
                attempt_map=attempt_map,
            )
            return None, attempt_map, hb, None, True
        except CodexError as exc:
            if hb.heartbeat_lost or exc.error_class == "heartbeat_lost":
                if exc.error_class == "heartbeat_lost" and exc.pre_send:
                    abort_unlaunched_attempts_and_release_jobs(
                        c,
                        attempt_ids=list(attempt_map.values()),
                        jobs=active_lease_jobs,
                        error_class="heartbeat_lost",
                        reason=str(exc),
                        now_ms=int(now_ms_fn()),
                        store_dir=resolved_store_dir,
                        batch_id=batch_id,
                        attempt_map=attempt_map,
                    )
                return _lost_result(attempt_map)
            if exc.error_class in _IMMEDIATE_PAPER_FAIL_CLASSES:
                record_account_connectivity_observation(
                    c,
                    batch_id=batch_id,
                    connectivity_proved=bool(exc.connectivity_proved),
                    now_ms=int(now_ms_fn()),
                )
                outs = [
                    JobFailureOutput(
                        job_id=j.job_id,
                        error_class=exc.error_class,
                        last_error=str(exc)[:500],
                        connectivity_proved=exc.connectivity_proved,
                    )
                    for j in sub_jobs
                ]
                return outs, attempt_map, hb, None, False
            if exc.error_class in _BATCH_SPLIT_CLASSES:
                att_ids = [attempt_map[j.job_id] for j in sub_jobs if j.job_id in attempt_map]
                if len(sub_jobs) <= 1:
                    record_account_connectivity_observation(
                        c,
                        batch_id=batch_id,
                        connectivity_proved=True,
                        now_ms=int(now_ms_fn()),
                    )
                    paper_cls = (
                        "paper_context_limit"
                        if exc.error_class == "batch_context_limit"
                        else "paper_output_limit"
                    )
                    outs = [
                        JobFailureOutput(
                            job_id=j.job_id,
                            error_class=paper_cls,
                            last_error=str(exc)[:500],
                            connectivity_proved=True,
                        )
                        for j in sub_jobs
                    ]
                    return outs, attempt_map, hb, None, False
                close_batch_split_attempts(
                    c,
                    att_ids,
                    error_class=exc.error_class,
                    now_ms=int(now_ms_fn()),
                )
                if depth >= MAX_BATCH_SPLIT_DEPTH:
                    release_unstarted_sibling_jobs(
                        c,
                        sub_jobs,
                        outcome="split_depth_limit",
                        last_error=(
                            f"Batch split depth ceiling {MAX_BATCH_SPLIT_DEPTH} reached for "
                            f"{len(sub_jobs)}-paper leaf: {exc}"
                        )[:500],
                        retry_at=None,
                    )
                    return None, attempt_map, hb, None, False
                mid = len(sub_jobs) // 2
                left = sub_jobs[:mid]
                right = sub_jobs[mid:]
                sub_queue.appendleft((right, depth + 1))
                sub_queue.appendleft((left, depth + 1))
                return None, attempt_map, hb, None, False
            if exc.account_level:
                uncalled = [j for q_sub, _ in sub_queue for j in q_sub]
                err_now_ms = int(now_ms_fn())
                eff_cls, cooldown_until = _rollback_batch_on_account_error(
                    c,
                    jobs=sub_jobs,
                    uncalled_siblings=uncalled,
                    attempt_map=attempt_map,
                    batch_id=batch_id,
                    exc=exc,
                    now_ms=err_now_ms,
                    store_dir=resolved_store_dir,
                    call_seq=session.last_call_seq,
                )
                sub_queue.clear()
                report.status = f"account_error_{eff_cls}"
                if account_fallback_out is not None:
                    account_fallback_out.append(int(cooldown_until))
                if account_fallback_at_out is not None:
                    account_fallback_at_out.append(err_now_ms)
                if eff_cls in (
                    "quota_exhausted",
                    "suspected_quota",
                    "rate_limited",
                ):
                    report.cooldown_resume_at = cooldown_until
                report.errors.append(str(exc))
                return None, attempt_map, hb, None, True
            return None, attempt_map, hb, exc, False
        except Exception as exc:
            if hb.heartbeat_lost:
                return _lost_result(attempt_map)
            return None, attempt_map, hb, exc, False


def _finalize_subcall_outputs(
    c: sqlite3.Connection,
    *,
    sub_jobs: Sequence[ClaimedJob],
    outputs: Sequence[JobSuccessOutput | JobFailureOutput],
    attempt_map: dict[int, int],
    cfg: ConsumerConfig,
    report: ConsumerReport,
    now_ms_fn: Callable[[], int],
    hb: LeaseHeartbeat | None,
) -> bool:
    """Finalize completed/failed outputs outside codex-account.lock. Returns False if heartbeat lost."""
    jobs_by_id = {j.job_id: j for j in sub_jobs}
    handled_job_ids: set[int] = set()
    for item in outputs:
        if hb is not None and hb.heartbeat_lost:
            report.batches_lost += 1
            report.status = "heartbeat_lost"
            return False
        job = jobs_by_id.get(item.job_id)
        if job is None:
            continue
        handled_job_ids.add(job.job_id)
        if isinstance(item, JobSuccessOutput):
            att_id = item.attempt_id if item.attempt_id is not None else attempt_map[job.job_id]
            res = complete_job(
                c,
                job,
                attempt_id=att_id,
                input_hash=item.input_hash,
                prompt_version=item.prompt_version,
                decision=item.decision,
                relevance=item.relevance,
                payload_json=item.payload_json,
                now_ms_fn=now_ms_fn,
            )
            if res.committed:
                report.jobs_succeeded += 1
            elif res.superseded:
                report.jobs_superseded += 1
            else:
                report.jobs_fenced += 1
        elif isinstance(item, JobFailureOutput):
            eff_delay_ms = item.retry_delay_ms
            if (
                item.next_retry_at is None
                and eff_delay_ms is None
                and item.error_class not in _IMMEDIATE_PAPER_FAIL_CLASSES
            ):
                eff_delay_ms = compute_exponential_backoff_ms(
                    job.attempt_count,
                    base_seconds=cfg.retry_base_seconds,
                    max_seconds=cfg.retry_max_seconds,
                )
            st = fail_job(
                c,
                job,
                error_class=item.error_class,
                last_error=item.last_error,
                attempt_id=attempt_map.get(job.job_id),
                next_retry_at=item.next_retry_at,
                retry_delay_ms=eff_delay_ms,
                now_ms_fn=now_ms_fn,
                connectivity_proved=item.connectivity_proved,
            )
            if st == "FAILED":
                report.jobs_failed += 1
            elif st == "RETRY_WAIT":
                report.jobs_retried += 1
            elif st == "SUPERSEDED":
                report.jobs_superseded += 1
            else:
                report.jobs_fenced += 1

    for j in sub_jobs:
        if j.job_id not in handled_job_ids:
            eff_delay_ms = compute_exponential_backoff_ms(
                j.attempt_count,
                base_seconds=cfg.retry_base_seconds,
                max_seconds=cfg.retry_max_seconds,
            )
            st = fail_job(
                c,
                j,
                error_class="unknown",
                last_error="Runner omitted job result",
                attempt_id=attempt_map.get(j.job_id),
                retry_delay_ms=eff_delay_ms,
                now_ms_fn=now_ms_fn,
            )
            if st == "FAILED":
                report.jobs_failed += 1
            elif st == "RETRY_WAIT":
                report.jobs_retried += 1
            elif st == "SUPERSEDED":
                report.jobs_superseded += 1
            else:
                report.jobs_fenced += 1
    return True


def _fail_on_runner_exception(
    c: sqlite3.Connection,
    *,
    active_jobs: Sequence[ClaimedJob],
    attempt_map: dict[int, int],
    uncalled_siblings: Sequence[ClaimedJob],
    runner_exc: Exception,
    cfg: ConsumerConfig,
    report: ConsumerReport,
    now_ms_fn: Callable[[], int],
) -> None:
    """Fail only the active child's jobs with attempt fencing and release uncalled siblings uncharged."""
    msg = f"Consumer runner error: {runner_exc}"[:500]
    for j in active_jobs:
        st = fail_job(
            c,
            j,
            error_class="unknown",
            last_error=msg,
            attempt_id=attempt_map.get(j.job_id),
            retry_delay_ms=compute_exponential_backoff_ms(
                j.attempt_count,
                base_seconds=cfg.retry_base_seconds,
                max_seconds=cfg.retry_max_seconds,
            ),
            now_ms_fn=now_ms_fn,
        )
        if st == "FAILED":
            report.jobs_failed += 1
        elif st == "RETRY_WAIT":
            report.jobs_retried += 1
        elif st == "SUPERSEDED":
            report.jobs_superseded += 1
        else:
            report.jobs_fenced += 1
    if uncalled_siblings:
        release_unstarted_sibling_jobs(
            c,
            uncalled_siblings,
            outcome="pending",
            last_error=f"Released uncalled sibling after active child error: {runner_exc}"[:500],
            retry_at=None,
        )
    raise ConsumerRuntimeError(
        f"Consumer runner raised unexpected error: {runner_exc}"
    ) from runner_exc


def run_consumer_once(
    *,
    db_path: str | os.PathLike[str] | None = None,
    store_dir: str | os.PathLike[str] | None = None,
    data_dir: str | os.PathLike[str] | None = None,
    assets_dir: str | os.PathLike[str] | None = None,
    legacy_profiles: list[str] | None = None,
    focus_path: str | os.PathLike[str] | None = None,
    worker_id: str | None = None,
    config: ConsumerConfig | None = None,
    runner: Callable[[Sequence[ClaimedJob], LeaseHeartbeat], Sequence[JobSuccessOutput | JobFailureOutput]] | None = None,
    account_lock_timeout: float | None = 5.0,
    consumer_lock_blocking: bool = False,
    now_ms_fn: Callable[[], int] = _default_now_ms,
    now_mono_fn: Callable[[], float] = time.monotonic,
) -> ConsumerReport:
    """Execute one locked Consumer trigger pass with startup recovery, session gating, and heartbeat."""
    cfg = config if config is not None else load_consumer_config(focus_path=focus_path)
    codex_cfg: CodexConfig | None = None
    snap_focus_text = cfg.focus_text
    snap_focus_hash = cfg.focus_hash
    snap_prompt_ver = cfg.prompt_version
    snap_profile = cfg.analysis_profile

    if runner is None:
        try:
            codex_cfg = load_codex_config()
            if not snap_focus_text or not snap_focus_hash:
                snap_profile, snap_focus_text, snap_focus_hash = validate_startup_profile_and_focus(
                    focus_path
                )
                snap_prompt_ver = os.environ.get(
                    "PROMPT_VERSION", DEFAULT_PROMPT_VERSION
                ).strip()
        except (CodexConfigError, ConfigError) as exc:
            raise ConsumerConfigError(str(exc)) from exc

    resolved_store_dir = get_store_dir(store_dir)
    resolved_db_path = get_db_path(db_path=db_path, store_dir=resolved_store_dir)
    initialize_database(db_path=resolved_db_path, store_dir=resolved_store_dir)

    effective_worker = worker_id or f"worker-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    report = ConsumerReport()

    def _drain_dirty_outside_account_lock(conn_obj: sqlite3.Connection) -> None:
        if not cfg.publish_dirty_dates:
            return
        drain_dirty_from_db(
            conn_obj,
            db_path=resolved_db_path,
            store_dir=resolved_store_dir,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile=snap_profile,
            legacy_profiles=legacy_profiles,
        )

    acquired_consumer_lock = False
    try:
        lock_ctx = file_lock(
            "consumer",
            store_dir=resolved_store_dir,
            blocking=consumer_lock_blocking,
        )
        with lock_ctx:
            acquired_consumer_lock = True
            c = db_conn(db_path=resolved_db_path, store_dir=resolved_store_dir)
            unwinding_exc = False
            try:
                startup = prepare_consumer_startup(
                    c,
                    current_profile=snap_profile,
                    now_ms=int(now_ms_fn()),
                    store_dir=resolved_store_dir,
                )
                report.run_id = startup.run_id
                remaining = cfg.max_papers_per_trigger
                account_fallback_holder: list[int] = []
                account_fallback_at_holder: list[int] = []
                run_start_mono = float(now_mono_fn())
                runtime_deadline_mono = (
                    run_start_mono + float(cfg.max_runtime_seconds)
                    if cfg.max_runtime_seconds is not None
                    else None
                )

                def _runtime_budget_exceeded() -> bool:
                    return (
                        cfg.max_runtime_seconds is not None
                        and (float(now_mono_fn()) - run_start_mono) >= cfg.max_runtime_seconds
                    )

                while True:
                    if remaining is not None and remaining <= 0:
                        break
                    if _runtime_budget_exceeded():
                        break
                    limit = (
                        cfg.llm_batch_size
                        if remaining is None
                        else min(cfg.llm_batch_size, remaining)
                    )

                    batch_jobs: list[ClaimedJob] = []
                    invalid_items: list[tuple[ClaimedJob, str]] = []
                    sub_queue: deque[tuple[list[ClaimedJob], int]] = deque()
                    call_runner = runner
                    sub_outputs: Sequence[JobSuccessOutput | JobFailureOutput] | None = None
                    sub_jobs: list[ClaimedJob] = []
                    attempt_map: dict[int, int] = {}
                    hb: LeaseHeartbeat | None = None
                    runner_exc: Exception | None = None
                    stop_trigger = False

                    try:
                        with codex_session(
                            c,
                            store_dir=resolved_store_dir,
                            lock_timeout=account_lock_timeout,
                            now_ms_fn=now_ms_fn,
                        ) as session:
                            if _runtime_budget_exceeded():
                                stop_trigger = True
                                break
                            batch_jobs = claim_jobs_in_session(
                                c,
                                session=session,
                                current_profile=snap_profile,
                                worker_id=effective_worker,
                                run_id=startup.run_id,
                                run_max_job_id=startup.run_max_job_id,
                                lease_seconds=cfg.job_lease_seconds,
                                now_ms=int(now_ms_fn()),
                                limit=limit,
                                authorization_enforcement=cfg.authorization_enforcement,
                                active_registry_snapshot_id=(
                                    cfg.authorization_registry_snapshot_id
                                ),
                                registry_path=cfg.authorization_registry_path,
                                now_ms_fn=now_ms_fn,
                            )
                            if not batch_jobs:
                                if cfg.authorization_enforcement:
                                    visibility = report_queue_claimability(
                                        c,
                                        current_profile=snap_profile,
                                        now_ms=int(now_ms_fn()),
                                        active_registry_snapshot_id=(
                                            cfg.authorization_registry_snapshot_id
                                        ),
                                        registry_path=cfg.authorization_registry_path,
                                        run_max_job_id=startup.run_max_job_id,
                                        run_id=startup.run_id,
                                    )
                                    report.claimable = visibility.claimable
                                    report.held = visibility.held
                                    report.held_reasons = dict(visibility.held_reasons)
                                    if report.status == "completed":
                                        if visibility.held > 0:
                                            report.status = "held"
                                        elif report.batches_run == 0:
                                            report.status = "idle"
                                elif report.batches_run == 0 and report.status == "completed":
                                    report.status = "idle"
                                break

                            report.claimed += len(batch_jobs)
                            if runner is None:
                                valid_jobs, invalid_items, prepared_map = _prepare_batch_inputs(
                                    c,
                                    batch_jobs,
                                    focus_hash=snap_focus_hash,
                                    prompt_version=snap_prompt_ver,
                                )
                                call_runner = _make_default_codex_runner(
                                    c,
                                    codex_cfg=codex_cfg,
                                    focus_text=snap_focus_text,
                                    focus_hash=snap_focus_hash,
                                    prompt_version=snap_prompt_ver,
                                    store_dir=resolved_store_dir,
                                    prepared_by_job_id=prepared_map,
                                    runtime_budget_exceeded_fn=_runtime_budget_exceeded,
                                    runtime_deadline_mono=runtime_deadline_mono,
                                    runtime_mono_fn=now_mono_fn,
                                )
                            else:
                                valid_jobs = list(batch_jobs)

                            if valid_jobs and _runtime_budget_exceeded():
                                _release_unstarted_claim(c, valid_jobs)
                                stop_trigger = True
                                break

                            if remaining is not None:
                                remaining -= len(valid_jobs)

                            if valid_jobs:
                                sub_queue.append((valid_jobs, 0))
                                sub_jobs, depth = sub_queue.popleft()
                                active_lease_jobs = list(sub_jobs) + [j for j, _ in invalid_items]
                                assert call_runner is not None
                                (
                                    sub_outputs,
                                    attempt_map,
                                    hb,
                                    runner_exc,
                                    stop_trigger,
                                ) = _execute_subcall_in_session(
                                    c,
                                    session=session,
                                    sub_jobs=sub_jobs,
                                    depth=depth,
                                    sub_queue=sub_queue,
                                    active_lease_jobs=active_lease_jobs,
                                    eff_runner=call_runner,
                                    resolved_db_path=resolved_db_path,
                                    resolved_store_dir=resolved_store_dir,
                                    effective_worker=effective_worker,
                                    cfg=cfg,
                                    report=report,
                                    now_ms_fn=now_ms_fn,
                                    runtime_budget_exceeded_fn=_runtime_budget_exceeded,
                                    runtime_deadline_mono=runtime_deadline_mono,
                                    runtime_mono_fn=now_mono_fn,
                                    account_fallback_out=account_fallback_holder,
                                    account_fallback_at_out=account_fallback_at_holder,
                                )
                    except QuotaPausedError as exc:
                        report.status = "paused_quota"
                        report.cooldown_resume_at = exc.resume_at
                        break
                    except RateLimitedError as exc:
                        report.status = "paused_rate_limit"
                        report.cooldown_resume_at = exc.resume_at
                        break
                    except LockAcquisitionError as exc:
                        report.status = "codex_busy"
                        report.errors.append(str(exc))
                        break

                    # Finalize invalid inputs outside codex-account.lock with 0 llm_attempts.
                    for inv_job, inv_reason in invalid_items:
                        st = fail_job(
                            c,
                            inv_job,
                            error_class="invalid_input",
                            last_error=inv_reason[:500],
                            now_ms_fn=now_ms_fn,
                        )
                        if st == "FAILED":
                            report.jobs_failed += 1
                        elif st == "SUPERSEDED":
                            report.jobs_superseded += 1
                        else:
                            report.jobs_fenced += 1

                    if runner_exc is not None:
                        _fail_on_runner_exception(
                            c,
                            active_jobs=sub_jobs,
                            attempt_map=attempt_map,
                            uncalled_siblings=[rem for q_sub, _ in sub_queue for rem in q_sub],
                            runner_exc=runner_exc,
                            cfg=cfg,
                            report=report,
                            now_ms_fn=now_ms_fn,
                        )

                    if sub_outputs is not None:
                        prev_succeeded = report.jobs_succeeded
                        ok_fin = _finalize_subcall_outputs(
                            c,
                            sub_jobs=sub_jobs,
                            outputs=sub_outputs,
                            attempt_map=attempt_map,
                            cfg=cfg,
                            report=report,
                            now_ms_fn=now_ms_fn,
                            hb=hb,
                        )
                        if not ok_fin:
                            stop_trigger = True
                        if report.jobs_succeeded > prev_succeeded:
                            _drain_dirty_outside_account_lock(c)

                    if stop_trigger:
                        break

                    # Execute any split sub-batches sequentially, re-entering codex-account.lock per call.
                    while sub_queue and not stop_trigger:
                        if _runtime_budget_exceeded():
                            pending_rem = [rem for q_sub, _ in sub_queue for rem in q_sub]
                            if pending_rem:
                                release_unstarted_sibling_jobs(
                                    c,
                                    pending_rem,
                                    outcome="pending",
                                    last_error="Released uncalled split sibling after runtime budget exceeded",
                                    retry_at=None,
                                )
                            sub_queue.clear()
                            stop_trigger = True
                            break
                        sub_jobs, depth = sub_queue.popleft()
                        pending_all = list(sub_jobs) + [rem for q_sub, _ in sub_queue for rem in q_sub]
                        sub_outputs = None
                        attempt_map = {}
                        hb = None
                        runner_exc = None
                        try:
                            with codex_session(
                                c,
                                store_dir=resolved_store_dir,
                                lock_timeout=account_lock_timeout,
                                now_ms_fn=now_ms_fn,
                                pending_jobs=pending_all,
                            ) as sub_session:
                                if _runtime_budget_exceeded():
                                    release_unstarted_sibling_jobs(
                                        c,
                                        pending_all,
                                        outcome="pending",
                                        last_error="Released uncalled split sibling after runtime budget exceeded during account-lock wait",
                                        retry_at=None,
                                    )
                                    sub_queue.clear()
                                    stop_trigger = True
                                    break
                                assert call_runner is not None
                                (
                                    sub_outputs,
                                    attempt_map,
                                    hb,
                                    runner_exc,
                                    stop_trigger,
                                ) = _execute_subcall_in_session(
                                    c,
                                    session=sub_session,
                                    sub_jobs=sub_jobs,
                                    depth=depth,
                                    sub_queue=sub_queue,
                                    active_lease_jobs=pending_all,
                                    eff_runner=call_runner,
                                    resolved_db_path=resolved_db_path,
                                    resolved_store_dir=resolved_store_dir,
                                    effective_worker=effective_worker,
                                    cfg=cfg,
                                    report=report,
                                    now_ms_fn=now_ms_fn,
                                    runtime_budget_exceeded_fn=_runtime_budget_exceeded,
                                    runtime_deadline_mono=runtime_deadline_mono,
                                    runtime_mono_fn=now_mono_fn,
                                    account_fallback_out=account_fallback_holder,
                                    account_fallback_at_out=account_fallback_at_holder,
                                )
                        except QuotaPausedError as exc:
                            report.status = "paused_quota"
                            report.cooldown_resume_at = exc.resume_at
                            stop_trigger = True
                            break
                        except RateLimitedError as exc:
                            report.status = "paused_rate_limit"
                            report.cooldown_resume_at = exc.resume_at
                            stop_trigger = True
                            break
                        except LockAcquisitionError as exc:
                            release_unstarted_sibling_jobs(
                                c,
                                pending_all,
                                outcome="codex_busy",
                                last_error=str(exc)[:500],
                                retry_at=None,
                            )
                            report.status = "codex_busy"
                            report.errors.append(str(exc))
                            stop_trigger = True
                            break

                        if runner_exc is not None:
                            _fail_on_runner_exception(
                                c,
                                active_jobs=sub_jobs,
                                attempt_map=attempt_map,
                                uncalled_siblings=[rem for q_sub, _ in sub_queue for rem in q_sub],
                                runner_exc=runner_exc,
                                cfg=cfg,
                                report=report,
                                now_ms_fn=now_ms_fn,
                            )

                        if sub_outputs is not None:
                            prev_succeeded = report.jobs_succeeded
                            ok_fin = _finalize_subcall_outputs(
                                c,
                                sub_jobs=sub_jobs,
                                outputs=sub_outputs,
                                attempt_map=attempt_map,
                                cfg=cfg,
                                report=report,
                                now_ms_fn=now_ms_fn,
                                hb=hb,
                            )
                            if not ok_fin:
                                stop_trigger = True
                            if report.jobs_succeeded > prev_succeeded:
                                _drain_dirty_outside_account_lock(c)

                    if stop_trigger:
                        break

                finish_ms = int(now_ms_fn())
                if report.status.startswith("account_error_") and not is_lock_held("codex-account"):
                    try:
                        with file_lock("codex-account", store_dir=resolved_store_dir, timeout=1.0):
                            rec_dl = time.monotonic() + 1.0
                            await_inflight_account_handoffs(resolved_store_dir, deadline_mono=rec_dl)
                            recover_pending_account_outcomes(
                                c,
                                now_ms=finish_ms,
                                expired_only=False,
                                store_dir=resolved_store_dir,
                                deadline_mono=rec_dl,
                                busy_cap_ms=1000,
                            )
                    except Exception as rec_exc:
                        logger.warning(
                            "Deferring Consumer exit account recovery to scheduler watchdog: %s",
                            rec_exc,
                        )
                was_capped = (
                    (remaining is not None and remaining <= 0)
                    or _runtime_budget_exceeded()
                )
                finalize_consumer_run_exit(
                    c,
                    current_profile=snap_profile,
                    baseline_ext_seq=startup.baseline_ext_seq,
                    finish_ms=finish_ms,
                    queue_status=report.status,
                    capped=was_capped,
                    fallback_next_run_at=(
                        account_fallback_holder[-1]
                        if account_fallback_holder
                        else report.cooldown_resume_at
                    ),
                    fallback_outcome_at=(
                        account_fallback_at_holder[-1]
                        if account_fallback_at_holder
                        else None
                    ),
                )
            except BaseException:
                unwinding_exc = True
                raise
            finally:
                try:
                    _drain_dirty_outside_account_lock(c)
                except Exception as pub_exc:
                    if not unwinding_exc:
                        raise
                    logger.warning(
                        "Consumer exit dirty drain failed while unwinding primary error: %s",
                        pub_exc,
                    )
                finally:
                    c.close()
    except LockAcquisitionError:
        report.status = "skipped_busy"
        return report
    finally:
        if acquired_consumer_lock:
            schedule_consumer_from_state(
                db_path=resolved_db_path,
                store_dir=resolved_store_dir,
                now_ms_fn=now_ms_fn,
            )

    return report


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Daily arXiv Consumer Queue Runner")
    ap.add_argument("--once", action="store_true", required=True, help="Run one consumer trigger cycle")
    ap.add_argument("--db-path", default=None, help="Path to store.sqlite3")
    ap.add_argument("--store-dir", default=None, help="Path to ARXIV_STORE_DIR")
    ap.add_argument("--focus-path", default=None, help="Path to research_focus.txt")
    args = ap.parse_args(argv)

    try:
        rep = run_consumer_once(
            db_path=args.db_path,
            store_dir=args.store_dir,
            focus_path=args.focus_path,
        )
    except (ConsumerConfigError, ConsumerRuntimeError) as exc:
        print(f"CONSUMER ERROR: {exc}", file=sys.stderr)
        return 2

    print(json.dumps(rep.__dict__, ensure_ascii=False, indent=2))
    if rep.status == "account_error_auth":
        return 3
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
