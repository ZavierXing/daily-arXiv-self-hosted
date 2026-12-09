"""Unified non-nested systemd user timer reconciliation for arxiv-consumer.service."""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sqlite3
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Callable, Sequence

from storage.config import get_db_path, get_store_dir
from storage.db import apply_busy_timeout, conn as db_conn, read_tx
from storage.locks import BoundedIOTimeoutError, LockAcquisitionError, file_lock, is_lock_held

logger = logging.getLogger(__name__)

DEFAULT_SCHEDULER_LOCK_TIMEOUT_SECONDS = 30.0
DEFAULT_SCHEDULER_COMMAND_BUDGET_SECONDS = 10.0
RESUME_UNIT_NAME = "arxiv-consumer-resume"
CONSUMER_SERVICE_UNIT = "arxiv-consumer.service"
_ACTIVE_SYSTEMD_STATES = frozenset({"active", "activating", "reloading"})
_KNOWN_SYSTEMD_STATES = frozenset(
    {"active", "activating", "reloading", "inactive", "deactivating", "failed", "maintenance"}
)
_MONOTONIC_TOLERANCE_US = 2_000_000
_TIMESPAN_TOKEN_RE = re.compile(
    r"(\d+(?:\.\d+)?)\s*(usec|us|μs|msec|ms|seconds|second|sec|s|minutes|minute|min|m|hours|hour|hr|h|days|day|d|weeks|week|w|months|month|M|years|year|y)(?=\s|$)"
)
_TIMESPAN_UNIT_US: dict[str, int] = {
    "usec": 1,
    "us": 1,
    "μs": 1,
    "msec": 1_000,
    "ms": 1_000,
    "seconds": 1_000_000,
    "second": 1_000_000,
    "sec": 1_000_000,
    "s": 1_000_000,
    "minutes": 60_000_000,
    "minute": 60_000_000,
    "min": 60_000_000,
    "m": 60_000_000,
    "hours": 3_600_000_000,
    "hour": 3_600_000_000,
    "hr": 3_600_000_000,
    "h": 3_600_000_000,
    "days": 86_400_000_000,
    "day": 86_400_000_000,
    "d": 86_400_000_000,
    "weeks": 7 * 86_400_000_000,
    "week": 7 * 86_400_000_000,
    "w": 7 * 86_400_000_000,
    "months": 2_629_800_000_000,
    "month": 2_629_800_000_000,
    "M": 2_629_800_000_000,
    "years": 31_557_600_000_000,
    "year": 31_557_600_000_000,
    "y": 31_557_600_000_000,
}


def _default_now_ms() -> int:
    return int(time.time() * 1000)


def _get_scheduler_command_budget(explicit: float | None = None) -> float:
    if explicit is not None:
        return max(0.1, float(explicit))
    raw = os.environ.get("SCHEDULER_COMMAND_BUDGET_SECONDS", "").strip()
    if not raw:
        return DEFAULT_SCHEDULER_COMMAND_BUDGET_SECONDS
    try:
        val = float(raw)
        return val if val > 0 else DEFAULT_SCHEDULER_COMMAND_BUDGET_SECONDS
    except ValueError:
        return DEFAULT_SCHEDULER_COMMAND_BUDGET_SECONDS


def _get_scheduler_lock_timeout(explicit: float | None = None) -> float:
    if explicit is not None:
        return float(explicit)
    raw = os.environ.get("SCHEDULER_LOCK_TIMEOUT_SECONDS", "").strip()
    if not raw:
        return DEFAULT_SCHEDULER_LOCK_TIMEOUT_SECONDS
    try:
        val = float(raw)
        return val if val > 0 else DEFAULT_SCHEDULER_LOCK_TIMEOUT_SECONDS
    except ValueError:
        return DEFAULT_SCHEDULER_LOCK_TIMEOUT_SECONDS


@dataclass(frozen=True)
class ScheduleReconcileResult:
    action: str
    ok: bool = True
    next_run_at: int | None = None
    delta_ms: int | None = None
    target_mono_us: int | None = None
    error: str | None = None


def _parse_systemd_timespan_us(raw: str) -> int | None:
    text = (raw or "").strip()
    if not text:
        return None
    low = text.lower()
    if low in ("infinity", "[not set]", "n/a"):
        return None
    if text.isdigit():
        return int(text)
    pos = 0
    total_us = 0
    matched_any = False
    for m in _TIMESPAN_TOKEN_RE.finditer(text):
        if text[pos : m.start()].strip():
            return None
        num_s, unit = m.group(1), m.group(2)
        mult = _TIMESPAN_UNIT_US.get(unit)
        if mult is None:
            mult = _TIMESPAN_UNIT_US.get(unit.lower())
        if mult is None:
            return None
        total_us += int(round(float(num_s) * mult))
        pos = m.end()
        matched_any = True
    if not matched_any or text[pos:].strip():
        return None
    return total_us


def _parse_timer_show_output(stdout: str) -> tuple[str | None, int | None]:
    lines = [ln.strip() for ln in (stdout or "").splitlines() if ln.strip()]
    if not lines:
        return None, None
    active_state: str | None = None
    pending_us: int | None = None
    for val in lines:
        if "=" in val:
            key, rhs = val.split("=", 1)
            k_norm = key.strip()
            v_norm = rhs.strip()
            if k_norm == "ActiveState" and v_norm:
                active_state = v_norm.lower()
            elif k_norm == "NextElapseUSecMonotonic":
                parsed = _parse_systemd_timespan_us(v_norm)
                if parsed is not None:
                    pending_us = parsed
            continue
        low = val.lower()
        if low in ("infinity", "[not set]", "n/a"):
            continue
        if low in _KNOWN_SYSTEMD_STATES and active_state is None:
            active_state = low
            continue
        parsed = _parse_systemd_timespan_us(val)
        if parsed is not None:
            pending_us = parsed
            continue
        if active_state is None:
            active_state = low
    return active_state, pending_us


def _recover_pending_account_before_schedule(
    *,
    db_path: str | os.PathLike[str],
    store_dir: str | os.PathLike[str],
    deadline_mono: float | None,
    now_ms: int,
) -> None:
    """Opportunistically recover durable account outcomes before reading schedule state; defer busy recovery to watchdog."""
    if not Path(db_path).exists():
        return
    if any(
        is_lock_held(name)
        for name in ("codex-account", "consumer-scheduler", "publish", "producer")
    ):
        return
    now_m = time.monotonic()
    if deadline_mono is not None:
        rem = float(deadline_mono) - now_m
        if rem <= 0.02:
            return
        rec_dl: float | None = now_m + min(0.5, rem * 0.4)
    else:
        rec_dl = now_m + 0.5

    from consumer.queue import (
        await_inflight_account_handoffs,
        recover_pending_account_outcomes,
    )

    with file_lock("codex-account", store_dir=store_dir, blocking=False):
        await_inflight_account_handoffs(store_dir, deadline_mono=rec_dl)
        cap_ms = max(10, min(500, int(max(0.01, rec_dl - time.monotonic()) * 1000)))
        rc = db_conn(
            db_path=db_path,
            store_dir=store_dir,
            busy_timeout_ms=cap_ms,
            deadline_mono=rec_dl,
        )
        try:
            apply_busy_timeout(rc, rec_dl, cap_ms=cap_ms)
            recover_pending_account_outcomes(
                rc,
                now_ms=now_ms,
                expired_only=False,
                store_dir=store_dir,
                deadline_mono=rec_dl,
                busy_cap_ms=cap_ms,
            )
        finally:
            rc.close()


def reconcile_consumer_schedule(
    *,
    db_path: str | os.PathLike[str] | None = None,
    store_dir: str | os.PathLike[str] | None = None,
    lock_timeout: float | None = None,
    command_budget_seconds: float | None = None,
    deadline_mono: float | None = None,
    now_ms_fn: Callable[[], int] = _default_now_ms,
    mono_ns_fn: Callable[[], int] = time.monotonic_ns,
    run_cmd: Callable[..., Any] = subprocess.run,
) -> ScheduleReconcileResult:
    """Reconcile consumer_state.next_run_at with systemd --user resume timer under consumer-scheduler.lock."""
    resolved_store_dir = get_store_dir(store_dir)
    resolved_db_path = get_db_path(db_path=db_path, store_dir=resolved_store_dir)
    if deadline_mono is not None and (deadline_mono - time.monotonic()) <= 0:
        raise LockAcquisitionError("Scheduler deadline exhausted before lock acquisition")

    try:
        _recover_pending_account_before_schedule(
            db_path=resolved_db_path,
            store_dir=resolved_store_dir,
            deadline_mono=deadline_mono,
            now_ms=int(now_ms_fn()),
        )
    except (LockAcquisitionError, sqlite3.DatabaseError, BoundedIOTimeoutError) as exc:
        logger.debug(
            "Deferring pending account recovery before schedule reconcile (watchdog will retry): %s",
            exc,
        )

    eff_timeout = _get_scheduler_lock_timeout(lock_timeout)
    if deadline_mono is not None:
        rem_lock = deadline_mono - time.monotonic()
        if rem_lock <= 0:
            raise LockAcquisitionError("Scheduler deadline exhausted before lock acquisition")
        eff_timeout = min(eff_timeout, rem_lock)
    eff_cmd_budget = _get_scheduler_command_budget(command_budget_seconds)

    with file_lock("consumer-scheduler", store_dir=resolved_store_dir, timeout=eff_timeout):
        if deadline_mono is not None:
            rem_after_lock = deadline_mono - time.monotonic()
            if rem_after_lock <= 0:
                return ScheduleReconcileResult(
                    action="error",
                    ok=False,
                    error="Scheduler deadline exhausted waiting for consumer-scheduler.lock",
                )
            eff_cmd_budget = min(eff_cmd_budget, rem_after_lock)
        budget_deadline_ns = int(mono_ns_fn()) + int(eff_cmd_budget * 1_000_000_000)

        def _exec(cmd: Sequence[str]) -> subprocess.CompletedProcess[str]:
            rem_ns = budget_deadline_ns - int(mono_ns_fn())
            if deadline_mono is not None:
                rem_wall_ns = int((deadline_mono - time.monotonic()) * 1_000_000_000)
                rem_ns = min(rem_ns, rem_wall_ns)
            if rem_ns <= 0:
                raise subprocess.TimeoutExpired(list(cmd), eff_cmd_budget)
            return run_cmd(
                list(cmd),
                capture_output=True,
                text=True,
                check=False,
                timeout=max(0.001, rem_ns / 1_000_000_000.0),
            )

        def _sample_clocks() -> tuple[int, int]:
            return int(now_ms_fn()), int(mono_ns_fn()) // 1000

        def _start_consumer_now(cur_next_run_at: int) -> ScheduleReconcileResult:
            start_proc = _exec(
                ["systemctl", "--user", "start", "--no-block", CONSUMER_SERVICE_UNIT]
            )
            if start_proc.returncode != 0:
                err = (start_proc.stderr or start_proc.stdout or f"rc={start_proc.returncode}").strip()
                logger.warning(
                    "resume_schedule_failed immediate start (%s): %s",
                    CONSUMER_SERVICE_UNIT,
                    err,
                )
                return ScheduleReconcileResult(
                    action="error",
                    ok=False,
                    next_run_at=cur_next_run_at,
                    delta_ms=0,
                    error=err,
                )
            return ScheduleReconcileResult(
                action="started_now",
                ok=True,
                next_run_at=cur_next_run_at,
                delta_ms=0,
            )

        try:
            c = db_conn(
                db_path=resolved_db_path,
                store_dir=resolved_store_dir,
                busy_timeout_ms=3000,
                deadline_mono=deadline_mono,
            )
            try:
                apply_busy_timeout(c, deadline_mono, cap_ms=3000)
                with read_tx(c):
                    row = c.execute(
                        "SELECT next_run_at FROM consumer_state WHERE id = 1"
                    ).fetchone()
                    next_run_at = int(row["next_run_at"]) if row is not None and row["next_run_at"] is not None else None
            finally:
                c.close()
        except sqlite3.OperationalError as exc:
            logger.warning("resume_schedule_failed sqlite read: %s", exc)
            return ScheduleReconcileResult(action="error", ok=False, error=str(exc))

        if next_run_at is None:
            return ScheduleReconcileResult(action="noop_none", ok=True, next_run_at=None)

        try:
            st_proc = _exec(
                [
                    "systemctl",
                    "--user",
                    "show",
                    CONSUMER_SERVICE_UNIT,
                    "-p",
                    "ActiveState",
                    "--value",
                ]
            )
            if st_proc.returncode == 0:
                svc_state = (st_proc.stdout or "").strip().lower()
                if svc_state in _ACTIVE_SYSTEMD_STATES:
                    return ScheduleReconcileResult(
                        action="noop_consumer_active",
                        ok=True,
                        next_run_at=next_run_at,
                    )

            now_ms, mono_us = _sample_clocks()
            delta_ms = max(0, next_run_at - now_ms)
            if delta_ms == 0:
                return _start_consumer_now(next_run_at)

            target_mono_us = mono_us + delta_ms * 1000
            tm_proc = _exec(
                [
                    "systemctl",
                    "--user",
                    "show",
                    f"{RESUME_UNIT_NAME}.timer",
                    "-p",
                    "ActiveState",
                    "-p",
                    "NextElapseUSecMonotonic",
                    "--value",
                ]
            )
            if tm_proc.returncode == 0:
                tm_state, pending_us = _parse_timer_show_output(tm_proc.stdout)
                if (
                    tm_state in _ACTIVE_SYSTEMD_STATES
                    and pending_us is not None
                    and abs(pending_us - target_mono_us) <= _MONOTONIC_TOLERANCE_US
                ):
                    return ScheduleReconcileResult(
                        action="noop_within_tolerance",
                        ok=True,
                        next_run_at=next_run_at,
                        delta_ms=delta_ms,
                        target_mono_us=target_mono_us,
                    )

            _exec(["systemctl", "--user", "stop", f"{RESUME_UNIT_NAME}.timer"])
            _exec(["systemctl", "--user", "reset-failed", f"{RESUME_UNIT_NAME}.service"])

            now_ms_post, mono_us_post = _sample_clocks()
            rem_delta_ms = max(0, next_run_at - now_ms_post)
            if rem_delta_ms == 0:
                return _start_consumer_now(next_run_at)
            post_target_mono_us = mono_us_post + rem_delta_ms * 1000

            run_proc = _exec(
                [
                    "systemd-run",
                    "--user",
                    f"--on-active={rem_delta_ms}ms",
                    "--timer-property=AccuracySec=1s",
                    f"--unit={RESUME_UNIT_NAME}",
                    "--collect",
                    "/usr/bin/systemctl",
                    "--user",
                    "start",
                    "--no-block",
                    CONSUMER_SERVICE_UNIT,
                ]
            )
            if run_proc.returncode != 0:
                err = (run_proc.stderr or run_proc.stdout or f"rc={run_proc.returncode}").strip()
                logger.warning("resume_schedule_failed systemd-run (%s): %s", RESUME_UNIT_NAME, err)
                return ScheduleReconcileResult(
                    action="error",
                    ok=False,
                    next_run_at=next_run_at,
                    delta_ms=rem_delta_ms,
                    target_mono_us=post_target_mono_us,
                    error=err,
                )
            return ScheduleReconcileResult(
                action="scheduled_timer",
                ok=True,
                next_run_at=next_run_at,
                delta_ms=rem_delta_ms,
                target_mono_us=post_target_mono_us,
            )
        except Exception as exc:
            logger.warning("resume_schedule_failed exception: %s", exc)
            return ScheduleReconcileResult(
                action="error",
                ok=False,
                next_run_at=next_run_at,
                error=str(exc),
            )


def schedule_consumer_from_state(
    *,
    db_path: str | os.PathLike[str] | None = None,
    store_dir: str | os.PathLike[str] | None = None,
    lock_timeout: float | None = None,
    command_budget_seconds: float | None = None,
    deadline_mono: float | None = None,
    now_ms_fn: Callable[[], int] = _default_now_ms,
    mono_ns_fn: Callable[[], int] = time.monotonic_ns,
    run_cmd: Callable[..., Any] = subprocess.run,
) -> ScheduleReconcileResult:
    """Best-effort out-of-lock entrypoint to sync consumer_state.next_run_at with systemd timer."""
    try:
        return reconcile_consumer_schedule(
            db_path=db_path,
            store_dir=store_dir,
            lock_timeout=lock_timeout,
            command_budget_seconds=command_budget_seconds,
            deadline_mono=deadline_mono,
            now_ms_fn=now_ms_fn,
            mono_ns_fn=mono_ns_fn,
            run_cmd=run_cmd,
        )
    except LockAcquisitionError as exc:
        logger.warning("resume_schedule_busy (deferring to periodic scheduler timer): %s", exc)
        return ScheduleReconcileResult(action="skipped_busy", ok=False, error=str(exc))
    except Exception as exc:
        logger.warning("resume_schedule_failed unexpected error: %s", exc)
        return ScheduleReconcileResult(action="error", ok=False, error=str(exc))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Daily arXiv Consumer Systemd Scheduler")
    sub = ap.add_subparsers(dest="cmd", required=True)
    rec = sub.add_parser("reconcile", help="Reconcile consumer_state.next_run_at with systemd timer")
    rec.add_argument("--db-path", default=None, help="Path to store.sqlite3")
    rec.add_argument("--store-dir", default=None, help="Path to ARXIV_STORE_DIR")
    rec.add_argument("--lock-timeout", type=float, default=None, help="Scheduler lock timeout seconds")
    args = ap.parse_args(argv)

    if args.cmd == "reconcile":
        try:
            res = reconcile_consumer_schedule(
                db_path=args.db_path,
                store_dir=args.store_dir,
                lock_timeout=args.lock_timeout,
            )
        except LockAcquisitionError as exc:
            res = ScheduleReconcileResult(action="skipped_busy", ok=False, error=str(exc))
            logger.warning("scheduler reconcile lock busy: %s", exc)
        print(json.dumps(asdict(res), ensure_ascii=False, indent=2))
        return 0 if res.ok else 1
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
