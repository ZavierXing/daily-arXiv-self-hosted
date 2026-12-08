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
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Sequence

from ai.llm import (
    CodexConfig,
    CodexConfigError,
    CodexError,
    MarkerParseError,
    build_analysis_prompt,
    compute_analysis_input_hash,
    load_codex_config,
    parse_analysis_markers,
    run_codex_exec,
    validate_startup_profile_and_focus,
)
from consumer.config import ConsumerConfig, ConsumerConfigError, load_consumer_config
from consumer.heartbeat import LeaseHeartbeat
from consumer.queue import (
    ClaimedJob,
    claim_jobs,
    complete_job,
    fail_job,
    prepare_consumer_startup,
    record_consumer_attempts,
    recover_pending_account_outcomes,
)
from storage.config import (
    DEFAULT_PROMPT_VERSION,
    ConfigError,
    get_db_path,
    get_store_dir,
)
from storage.db import conn as db_conn, write_tx
from storage.locks import LockAcquisitionError, file_lock
from storage.migrate import initialize_database

logger = logging.getLogger(__name__)


def _default_now_ms() -> int:
    return int(time.time() * 1000)


class ConsumerRuntimeError(RuntimeError):
    """Raised when Consumer runtime encounters an unrecoverable configuration or driver gap."""


class AccountCooldownError(RuntimeError):
    """Base error raised when account quota or rate-limit cooldown prevents claiming."""

    def __init__(self, message: str, *, resume_at: int) -> None:
        super().__init__(message)
        self.resume_at = int(resume_at)


class QuotaPausedError(AccountCooldownError):
    """Raised when consumer_state.quota_resume_at is still in the future."""

    def __init__(self, resume_at: int) -> None:
        super().__init__(f"Codex account quota paused until {resume_at}", resume_at=resume_at)


class RateLimitedError(AccountCooldownError):
    """Raised when consumer_state.rate_limit_until is still in the future."""

    def __init__(self, retry_at: int) -> None:
        super().__init__(f"Codex account rate-limited until {retry_at}", resume_at=retry_at)


@dataclass(frozen=True)
class JobSuccessOutput:
    job_id: int
    input_hash: str
    prompt_version: str
    decision: str
    relevance: int | None
    payload_json: str


@dataclass(frozen=True)
class JobFailureOutput:
    job_id: int
    error_class: str
    last_error: str
    next_retry_at: int | None = None
    retry_delay_ms: int | None = None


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
    cooldown_resume_at: int | None = None
    errors: list[str] = field(default_factory=list)


class ConsumerAccountSession:
    """Acquires codex-account.lock, recovers outcomes, and verifies cooldowns before claim."""

    def __init__(
        self,
        c: sqlite3.Connection,
        *,
        store_dir: Path,
        lock_timeout: float | None = 5.0,
        now_ms_fn: Callable[[], int] = _default_now_ms,
    ) -> None:
        self._conn = c
        self._store_dir = store_dir
        self._lock_timeout = lock_timeout
        self._now_ms_fn = now_ms_fn
        self._lock_cm: Any = None
        self.is_active = False

    def __enter__(self) -> ConsumerAccountSession:
        cm = file_lock("codex-account", store_dir=self._store_dir, timeout=self._lock_timeout)
        cm.__enter__()
        self._lock_cm = cm
        try:
            now_ms = int(self._now_ms_fn())
            recover_pending_account_outcomes(self._conn, now_ms=now_ms, expired_only=False)
            state = self._conn.execute(
                "SELECT quota_resume_at, rate_limit_until FROM consumer_state WHERE id = 1"
            ).fetchone()
            if state is not None:
                q_res = state["quota_resume_at"]
                r_lim = state["rate_limit_until"]
                if q_res is not None and int(q_res) > now_ms:
                    raise QuotaPausedError(int(q_res))
                if r_lim is not None and int(r_lim) > now_ms:
                    raise RateLimitedError(int(r_lim))
            self.is_active = True
            return self
        except BaseException:
            self.is_active = False
            self._lock_cm = None
            cm.__exit__(None, None, None)
            raise

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.is_active = False
        cm = self._lock_cm
        self._lock_cm = None
        if cm is not None:
            cm.__exit__(exc_type, exc, tb)
        return False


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
    attempt_map: dict[int, int],
    exc: CodexError,
    now_ms: int,
) -> None:
    """Persist account-level outcome and roll back claimed PROCESSING jobs without consuming attempts."""
    if exc.error_class == "auth":
        new_status = "PENDING"
        next_retry: int | None = None
    elif exc.error_class in ("quota_exhausted", "suspected_quota"):
        new_status = "DEFERRED_QUOTA"
        next_retry = now_ms + 60_000
    else:
        new_status = "RETRY_WAIT"
        next_retry = now_ms + 60_000

    with write_tx(c):
        for j in jobs:
            att_id = attempt_map.get(j.job_id)
            if att_id is not None:
                c.execute(
                    """UPDATE llm_attempts
                       SET outcome = ?,
                           error_class = ?,
                           retry_at = ?,
                           finished_at = ?,
                           outcome_at = ?,
                           consumed_at = ?
                       WHERE attempt_id = ?
                         AND consumed_at IS NULL""",
                    (
                        exc.error_class,
                        exc.error_class,
                        next_retry,
                        now_ms,
                        now_ms,
                        now_ms,
                        att_id,
                    ),
                )
            c.execute(
                """UPDATE analysis_jobs
                   SET status = ?,
                       attempt_count = MAX(attempt_count - 1, 0),
                       last_error = ?,
                       error_class = ?,
                       lease_until = NULL,
                       worker_id = NULL,
                       next_retry_at = ?
                   WHERE job_id = ?
                     AND status = 'PROCESSING'
                     AND worker_id = ?
                     AND lease_token = ?""",
                (
                    new_status,
                    str(exc)[:500],
                    exc.error_class,
                    next_retry,
                    j.job_id,
                    j.worker_id,
                    j.lease_token,
                ),
            )


def _make_default_codex_runner(
    c: sqlite3.Connection,
    *,
    codex_cfg: CodexConfig,
    focus_text: str,
    focus_hash: str,
    prompt_version: str,
) -> Callable[[Sequence[ClaimedJob], LeaseHeartbeat], Sequence[JobSuccessOutput | JobFailureOutput]]:
    def _runner(
        jobs: Sequence[ClaimedJob], hb: LeaseHeartbeat
    ) -> Sequence[JobSuccessOutput | JobFailureOutput]:
        paper_inputs: list[dict[str, str]] = []
        input_hashes: dict[int, str] = {}
        for j in jobs:
            row = c.execute(
                "SELECT title, summary FROM paper_versions WHERE arxiv_id = ? AND version = ?",
                (j.arxiv_id, j.version),
            ).fetchone()
            if row is None:
                return [
                    JobFailureOutput(
                        job_id=job.job_id,
                        error_class="unknown",
                        last_error=f"Missing paper_versions row for {j.arxiv_id} v{j.version}",
                    )
                    for job in jobs
                ]
            title = str(row["title"])
            summary = str(row["summary"])
            paper_inputs.append({"title": title, "summary": summary})
            input_hashes[j.job_id] = compute_analysis_input_hash(
                title=title,
                summary=summary,
                research_focus_hash=focus_hash,
                prompt_version=prompt_version,
            )

        prompt = build_analysis_prompt(paper_inputs, focus_text=focus_text)
        try:
            raw_text = run_codex_exec(
                prompt,
                config=codex_cfg,
                heartbeat=hb,
                item_count=len(jobs),
            )
            parsed = parse_analysis_markers(raw_text, expected_count=len(jobs))
        except CodexError as exc:
            if exc.error_class == "heartbeat_lost" or exc.account_level:
                raise
            mapped_cls = (
                "unknown"
                if exc.error_class in ("batch_context_limit", "batch_output_limit")
                else exc.error_class
            )
            return [
                JobFailureOutput(
                    job_id=j.job_id,
                    error_class=mapped_cls,
                    last_error=str(exc)[:500],
                )
                for j in jobs
            ]
        except MarkerParseError as exc:
            return [
                JobFailureOutput(
                    job_id=j.job_id,
                    error_class="json",
                    last_error=str(exc)[:500],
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

    return _runner


def run_consumer_once(
    *,
    db_path: str | os.PathLike[str] | None = None,
    store_dir: str | os.PathLike[str] | None = None,
    focus_path: str | os.PathLike[str] | None = None,
    worker_id: str | None = None,
    config: ConsumerConfig | None = None,
    runner: Callable[[Sequence[ClaimedJob], LeaseHeartbeat], Sequence[JobSuccessOutput | JobFailureOutput]] | None = None,
    account_lock_timeout: float | None = 5.0,
    consumer_lock_blocking: bool = False,
    now_ms_fn: Callable[[], int] = _default_now_ms,
) -> ConsumerReport:
    """Execute one locked Consumer trigger pass with startup recovery, session gating, and heartbeat."""
    cfg = config if config is not None else load_consumer_config(focus_path=focus_path)
    resolved_store_dir = get_store_dir(store_dir)
    resolved_db_path = get_db_path(db_path=db_path, store_dir=resolved_store_dir)
    initialize_database(db_path=resolved_db_path, store_dir=resolved_store_dir)

    effective_worker = worker_id or f"worker-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    report = ConsumerReport()

    try:
        lock_ctx = file_lock(
            "consumer",
            store_dir=resolved_store_dir,
            blocking=consumer_lock_blocking,
        )
        with lock_ctx:
            c = db_conn(db_path=resolved_db_path, store_dir=resolved_store_dir)
            try:
                startup = prepare_consumer_startup(
                    c,
                    current_profile=cfg.analysis_profile,
                    now_ms=int(now_ms_fn()),
                )
                report.run_id = startup.run_id
                remaining = cfg.max_papers_per_trigger

                while True:
                    if remaining is not None and remaining <= 0:
                        break
                    limit = (
                        cfg.llm_batch_size
                        if remaining is None
                        else min(cfg.llm_batch_size, remaining)
                    )

                    batch_jobs: list[ClaimedJob] = []
                    attempt_map: dict[int, int] = {}
                    batch_outputs: Sequence[JobSuccessOutput | JobFailureOutput] | None = None
                    hb: LeaseHeartbeat | None = None
                    runner_exc: Exception | None = None

                    try:
                        with ConsumerAccountSession(
                            c,
                            store_dir=resolved_store_dir,
                            lock_timeout=account_lock_timeout,
                            now_ms_fn=now_ms_fn,
                        ) as session:
                            batch_jobs = claim_jobs_in_session(
                                c,
                                session=session,
                                current_profile=cfg.analysis_profile,
                                worker_id=effective_worker,
                                run_id=startup.run_id,
                                run_max_job_id=startup.run_max_job_id,
                                lease_seconds=cfg.job_lease_seconds,
                                now_ms=int(now_ms_fn()),
                                limit=limit,
                            )
                            if not batch_jobs:
                                if report.batches_run == 0 and report.status == "completed":
                                    report.status = "idle"
                                break

                            eff_runner = runner
                            if eff_runner is None:
                                try:
                                    codex_cfg = load_codex_config()
                                    _prof, focus_text, focus_hash = validate_startup_profile_and_focus(focus_path)
                                    prompt_ver = os.environ.get("PROMPT_VERSION", DEFAULT_PROMPT_VERSION).strip()
                                except (CodexConfigError, ConfigError) as exc:
                                    _release_unstarted_claim(c, batch_jobs)
                                    raise ConsumerConfigError(str(exc)) from exc
                                eff_runner = _make_default_codex_runner(
                                    c,
                                    codex_cfg=codex_cfg,
                                    focus_text=focus_text,
                                    focus_hash=focus_hash,
                                    prompt_version=prompt_ver,
                                )

                            report.claimed += len(batch_jobs)
                            if remaining is not None:
                                remaining -= len(batch_jobs)

                            batch_id = f"batch-{int(now_ms_fn())}-{uuid.uuid4().hex[:8]}"
                            attempt_map = record_consumer_attempts(
                                c,
                                jobs=batch_jobs,
                                batch_id=batch_id,
                                now_ms_fn=now_ms_fn,
                            )

                            hb = LeaseHeartbeat(
                                db_path=resolved_db_path,
                                store_dir=resolved_store_dir,
                                jobs=batch_jobs,
                                worker_id=effective_worker,
                                lease_seconds=cfg.job_lease_seconds,
                                heartbeat_seconds=cfg.lease_heartbeat_seconds,
                                safety_margin_seconds=cfg.heartbeat_safety_margin_seconds,
                                busy_retry_seconds=cfg.heartbeat_busy_retry_seconds,
                                now_ms_fn=now_ms_fn,
                            )
                            if not hb.renew_once() or hb.heartbeat_lost:
                                report.batches_lost += 1
                                report.status = "heartbeat_lost"
                                break

                            report.batches_run += 1
                            with hb:
                                try:
                                    batch_outputs = eff_runner(batch_jobs, hb)
                                except CodexError as exc:
                                    if hb.heartbeat_lost:
                                        batch_outputs = None
                                    elif exc.account_level:
                                        _rollback_batch_on_account_error(
                                            c,
                                            jobs=batch_jobs,
                                            attempt_map=attempt_map,
                                            exc=exc,
                                            now_ms=int(now_ms_fn()),
                                        )
                                        report.status = f"account_error_{exc.error_class}"
                                        report.errors.append(str(exc))
                                        batch_outputs = None
                                        break
                                    else:
                                        runner_exc = exc
                                except Exception as exc:
                                    if hb.heartbeat_lost:
                                        batch_outputs = None
                                    else:
                                        runner_exc = exc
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

                    if hb is not None and hb.heartbeat_lost:
                        # Discard the entire affected response without parsing or committing results.
                        batch_outputs = None
                        report.batches_lost += 1
                        report.status = "heartbeat_lost"
                        break

                    if runner_exc is not None:
                        for j in batch_jobs:
                            fail_job(
                                c,
                                j,
                                error_class="unknown",
                                last_error=f"Consumer runner error: {runner_exc}"[:500],
                                now_ms_fn=now_ms_fn,
                            )
                        raise ConsumerRuntimeError(
                            f"Consumer runner raised unexpected error: {runner_exc}"
                        ) from runner_exc

                    if batch_outputs is None:
                        if report.status.startswith("account_error_"):
                            break
                        continue

                    # Finalize outputs strictly outside codex-account.lock
                    jobs_by_id = {j.job_id: j for j in batch_jobs}
                    handled_job_ids: set[int] = set()
                    for item in batch_outputs:
                        if hb is not None and hb.heartbeat_lost:
                            report.batches_lost += 1
                            report.status = "heartbeat_lost"
                            break
                        job = jobs_by_id.get(item.job_id)
                        if job is None:
                            continue
                        handled_job_ids.add(job.job_id)
                        if isinstance(item, JobSuccessOutput):
                            res = complete_job(
                                c,
                                job,
                                attempt_id=attempt_map[job.job_id],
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
                            st = fail_job(
                                c,
                                job,
                                error_class=item.error_class,
                                last_error=item.last_error,
                                next_retry_at=item.next_retry_at,
                                retry_delay_ms=item.retry_delay_ms,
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

                    if report.status == "heartbeat_lost":
                        break

                    for j in batch_jobs:
                        if j.job_id not in handled_job_ids:
                            st = fail_job(
                                c,
                                j,
                                error_class="unknown",
                                last_error="Runner omitted job result",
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

                finish_ms = int(now_ms_fn())
                with write_tx(c):
                    c.execute(
                        """UPDATE consumer_state
                           SET last_run_finished_at = ?,
                               updated_at = ?
                           WHERE id = 1""",
                        (finish_ms, finish_ms),
                    )
            finally:
                c.close()
    except LockAcquisitionError:
        report.status = "skipped_busy"
        return report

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
