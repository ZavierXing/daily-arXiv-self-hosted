"""Background and synchronous per-(job_id, lease_token) lease heartbeat renewal."""

from __future__ import annotations

import logging
import os
import signal
import sqlite3
import subprocess
import threading
import time
from pathlib import Path
from typing import Any, Callable, Iterable, Sequence

from consumer.config import HEARTBEAT_SQLITE_TIMEOUT_SECONDS
from consumer.queue import ClaimedJob, record_pre_launch_abort_proof
from storage.db import conn as db_conn

logger = logging.getLogger(__name__)


def _default_now_ms() -> int:
    return int(time.time() * 1000)


def _is_sqlite_lock_or_transient(exc: sqlite3.Error) -> bool:
    msg = str(exc).lower()
    return isinstance(exc, sqlite3.OperationalError) or "locked" in msg or "busy" in msg


def _handle_sqlite_retry_error(
    hb_conn: sqlite3.Connection,
    *,
    exc: sqlite3.Error,
    phase_label: str,
    safety_deadline_ms: int,
    busy_retry_seconds: float,
    now_ms_fn: Callable[[], int],
    stop_event: threading.Event | None,
    on_lost: Callable[[str], None] | None,
) -> str:
    """Rollback partial tx and sleep within safety window; return 'retry', 'lost', or 'stopped'."""
    try:
        if hb_conn.in_transaction:
            hb_conn.execute("ROLLBACK")
    except sqlite3.Error:
        pass
    if not _is_sqlite_lock_or_transient(exc):
        if on_lost is not None:
            on_lost(f"Heartbeat SQLite error {phase_label}: {exc}")
        return "lost"
    after_err_ms = int(now_ms_fn())
    rem_after = safety_deadline_ms - after_err_ms
    if rem_after <= 0:
        if on_lost is not None:
            on_lost(f"Heartbeat exhausted safety window {phase_label} ({exc})")
        return "lost"
    sleep_s = min(float(busy_retry_seconds), max(0.0, rem_after / 1000.0))
    if stop_event is not None:
        if stop_event.wait(sleep_s):
            return "stopped"
    else:
        time.sleep(sleep_s)
    return "retry"


_UNSAFE_SAME_GROUP = -1


def spawn_session_process(
    args: Sequence[str] | str,
    **popen_kwargs: Any,
) -> tuple[subprocess.Popen[Any], int]:
    """Spawn a subprocess in its own isolated session; returns (Popen, pgid == pid)."""
    if popen_kwargs.get("preexec_fn") is not None:
        raise ValueError("spawn_session_process() forbids preexec_fn alongside start_new_session=True")
    if popen_kwargs.get("process_group") is not None:
        raise ValueError("spawn_session_process() forbids process_group alongside start_new_session=True")
    if "start_new_session" in popen_kwargs and popen_kwargs["start_new_session"] is not True:
        raise ValueError("spawn_session_process() requires start_new_session=True")

    kwargs = dict(popen_kwargs)
    kwargs.pop("preexec_fn", None)
    kwargs.pop("process_group", None)
    kwargs["start_new_session"] = True
    proc = subprocess.Popen(args, **kwargs)
    return proc, int(proc.pid)


def _resolve_safe_pgid(
    proc: subprocess.Popen[bytes] | subprocess.Popen[str],
    pgid: int | None,
) -> int | None:
    """Resolve a safe positive process-group ID distinct from caller's group, or None if unsafe."""
    caller_pgid = os.getpgrp()
    if pgid == _UNSAFE_SAME_GROUP:
        return None
    if pgid is not None:
        resolved: int | None = int(pgid)
    else:
        try:
            resolved = os.getpgid(proc.pid)
        except ProcessLookupError:
            resolved = None
        except Exception:
            resolved = None

    if resolved is None or resolved <= 0 or resolved == caller_pgid:
        logger.error(
            "Unsafe process group %r (caller_pgid=%s) for child pid=%s; refusing killpg and signaling leader only",
            resolved,
            caller_pgid,
            proc.pid,
        )
        return None
    return resolved


def terminate_process_group(
    proc: subprocess.Popen[bytes] | subprocess.Popen[str],
    *,
    pgid: int | None = None,
    deadline_mono: float | None = None,
    max_wait_seconds: float = 5.0,
) -> None:
    """Terminate an external CLI process group (never caller's own or <=0 group) and reap within one budget."""
    safe_pgid = _resolve_safe_pgid(proc, pgid)
    if safe_pgid is not None:
        try:
            os.killpg(safe_pgid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        except Exception:
            pass

    try:
        if proc.poll() is None:
            proc.kill()
    except Exception:
        pass

    eff_wait = max(0.0, float(max_wait_seconds))
    if deadline_mono is not None:
        eff_wait = min(eff_wait, max(0.0, deadline_mono - time.monotonic()))
    if eff_wait <= 0.0:
        try:
            proc.poll()
        except Exception:
            pass
        return

    try:
        proc.wait(timeout=eff_wait)
    except Exception:
        pass


def renew_job_leases(
    hb_conn: sqlite3.Connection,
    *,
    jobs: Iterable[ClaimedJob],
    worker_id: str,
    lease_seconds: int,
    safety_margin_seconds: int,
    busy_retry_seconds: float = 2.0,
    now_ms_fn: Callable[[], int] = _default_now_ms,
    stop_event: threading.Event | None = None,
    on_lost: Callable[[str], None] | None = None,
) -> bool:
    """Renew per-(job_id, lease_token) leases with post-lock deadline verification."""
    job_list = list(jobs)
    if not job_list:
        return True

    margin_ms = int(safety_margin_seconds) * 1000
    lease_ms = int(lease_seconds) * 1000
    min_old_lease = min(int(j.lease_until) for j in job_list)
    safety_deadline_ms = min_old_lease - margin_ms

    values_sql = ", ".join("(?, ?)" for _ in job_list)
    pair_params: list[object] = []
    for j in job_list:
        pair_params.extend([int(j.job_id), int(j.lease_token)])

    while True:
        if stop_event is not None and stop_event.is_set():
            return True

        pre_now_ms = int(now_ms_fn())
        rem_ms = safety_deadline_ms - pre_now_ms
        if rem_ms <= 0:
            if on_lost is not None:
                on_lost(
                    f"Heartbeat safety deadline expired before lock attempt (rem_ms={rem_ms})"
                )
            return False

        clamped_busy_ms = max(1, min(int(HEARTBEAT_SQLITE_TIMEOUT_SECONDS * 1000), rem_ms))
        try:
            hb_conn.execute(f"PRAGMA busy_timeout={clamped_busy_ms}")
            hb_conn.execute("BEGIN IMMEDIATE")
        except sqlite3.Error as exc:
            outcome = _handle_sqlite_retry_error(
                hb_conn,
                exc=exc,
                phase_label="before lock",
                safety_deadline_ms=safety_deadline_ms,
                busy_retry_seconds=busy_retry_seconds,
                now_ms_fn=now_ms_fn,
                stop_event=stop_event,
                on_lost=on_lost,
            )
            if outcome == "stopped":
                return True
            if outcome == "lost":
                return False
            continue

        # Lock acquired: resample wall clock immediately before modifying any rows.
        lock_now_ms = int(now_ms_fn())
        if lock_now_ms >= safety_deadline_ms:
            try:
                hb_conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            if on_lost is not None:
                on_lost(
                    f"Heartbeat acquired write lock at lock_now_ms={lock_now_ms} >= "
                    f"safety_deadline_ms={safety_deadline_ms}; rolling back"
                )
            return False

        new_lease_until = lock_now_ms + lease_ms
        sql = f"""
            WITH claimed(job_id, lease_token) AS (
                VALUES {values_sql}
            )
            UPDATE analysis_jobs
            SET lease_until = ?
            WHERE status = 'PROCESSING'
              AND worker_id = ?
              AND lease_until >= ?
              AND EXISTS (
                  SELECT 1
                  FROM claimed c
                  WHERE c.job_id = analysis_jobs.job_id
                    AND c.lease_token = analysis_jobs.lease_token
              )
            RETURNING job_id
        """
        try:
            rows = hb_conn.execute(
                sql,
                (*pair_params, new_lease_until, worker_id, lock_now_ms),
            ).fetchall()
            if len(rows) != len(job_list):
                hb_conn.execute("ROLLBACK")
                if on_lost is not None:
                    on_lost(
                        f"Heartbeat fencing mismatch: renewed {len(rows)} of {len(job_list)} jobs"
                    )
                return False
            hb_conn.execute("COMMIT")
        except sqlite3.Error as exc:
            outcome = _handle_sqlite_retry_error(
                hb_conn,
                exc=exc,
                phase_label="during UPDATE",
                safety_deadline_ms=safety_deadline_ms,
                busy_retry_seconds=busy_retry_seconds,
                now_ms_fn=now_ms_fn,
                stop_event=stop_event,
                on_lost=on_lost,
            )
            if outcome == "stopped":
                return True
            if outcome == "lost":
                return False
            continue

        for j in job_list:
            j.lease_until = new_lease_until
        return True


class LeaseHeartbeat:
    """Manages periodic independent-connection lease renewal and process-group kill on loss."""

    def __init__(
        self,
        *,
        db_path: str | os.PathLike[str] | None,
        store_dir: str | os.PathLike[str] | None,
        jobs: Iterable[ClaimedJob],
        worker_id: str,
        lease_seconds: int,
        heartbeat_seconds: float,
        safety_margin_seconds: int,
        busy_retry_seconds: float = 2.0,
        now_ms_fn: Callable[[], int] = _default_now_ms,
    ) -> None:
        self._db_path = Path(db_path) if db_path is not None else None
        self._store_dir = Path(store_dir) if store_dir is not None else None
        self._jobs = list(jobs)
        self._worker_id = worker_id
        self._lease_seconds = int(lease_seconds)
        self._heartbeat_seconds = float(heartbeat_seconds)
        self._safety_margin_seconds = int(safety_margin_seconds)
        self._busy_retry_seconds = float(busy_retry_seconds)
        self._now_ms_fn = now_ms_fn

        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._procs: dict[int, tuple[subprocess.Popen[bytes] | subprocess.Popen[str], int]] = {}
        self._lost_event = threading.Event()
        self._lost_reason: str | None = None
        self._renew_count = 0
        self._pre_launch_batch_id: str | None = None
        self._pre_launch_attempt_map: dict[int, int] = {}
        self._pre_launch_jobs: tuple[ClaimedJob, ...] = ()
        self._pre_launch_proof_path: Path | None = None

    @property
    def heartbeat_lost(self) -> bool:
        return self._lost_event.is_set()

    @property
    def lost_reason(self) -> str | None:
        return self._lost_reason

    @property
    def renew_count(self) -> int:
        with self._lock:
            return self._renew_count

    @property
    def safety_deadline_ms(self) -> int:
        margin_ms = int(self._safety_margin_seconds) * 1000
        return min(int(j.lease_until) for j in self._jobs) - margin_ms

    def _safety_deadline_ms(self) -> int:
        return self.safety_deadline_ms

    def mark_lost(self, reason: str) -> None:
        """Publicly trip lease loss and terminate any registered child process groups."""
        self._trigger_loss(reason)

    def set_pre_launch_context(
        self,
        *,
        batch_id: str,
        attempt_map: dict[int, int],
        jobs: Sequence[ClaimedJob],
    ) -> None:
        """Bind committed attempt/job ownership tuples so pre-spawn gates can persist no-launch proof."""
        with self._lock:
            self._pre_launch_batch_id = batch_id
            self._pre_launch_attempt_map = dict(attempt_map)
            self._pre_launch_jobs = tuple(jobs)

    def record_pre_launch_abort(
        self,
        reason: str,
        *,
        error_class: str = "heartbeat_lost",
    ) -> Path | None:
        """Persist durable pre-launch abort proof in the private store before SQLite abort retry."""
        with self._lock:
            if self._pre_launch_proof_path is not None and self._pre_launch_proof_path.is_file():
                return self._pre_launch_proof_path
            batch_id = self._pre_launch_batch_id
            attempt_map = dict(self._pre_launch_attempt_map)
            jobs = self._pre_launch_jobs or tuple(self._jobs)
        if self._store_dir is None or not attempt_map:
            return None
        path = record_pre_launch_abort_proof(
            self._store_dir,
            batch_id=batch_id,
            attempt_ids=list(attempt_map.values()),
            jobs=jobs,
            attempt_map=attempt_map,
            error_class=error_class,
            reason=reason,
            now_ms=int(self._now_ms_fn()),
        )
        with self._lock:
            self._pre_launch_proof_path = path
        return path

    def check_safety_deadline(self, *, trigger_loss: bool = True) -> bool:
        """Return True iff heartbeat has not lost lease and wall clock is strictly before safety deadline."""
        if self._lost_event.is_set():
            return False
        if not self._jobs:
            return True
        now_ms = int(self._now_ms_fn())
        deadline_ms = self.safety_deadline_ms
        if now_ms >= deadline_ms:
            if trigger_loss:
                self._trigger_loss(
                    f"Lease safety deadline reached before launch (now_ms={now_ms} >= safety_deadline_ms={deadline_ms})"
                )
            return False
        return True

    def register_process(
        self,
        proc: subprocess.Popen[bytes] | subprocess.Popen[str],
        *,
        pgid: int | None = None,
    ) -> int | None:
        safe_pgid = _resolve_safe_pgid(proc, pgid)
        stored_pgid = safe_pgid if safe_pgid is not None else _UNSAFE_SAME_GROUP

        with self._lock:
            already_lost = self._lost_event.is_set()
            if not already_lost:
                self._procs[id(proc)] = (proc, stored_pgid)
        if already_lost:
            terminate_process_group(proc, pgid=stored_pgid)
        return safe_pgid

    def unregister_process(
        self, proc: subprocess.Popen[bytes] | subprocess.Popen[str]
    ) -> None:
        with self._lock:
            self._procs.pop(id(proc), None)

    def _trigger_loss(self, reason: str) -> None:
        with self._lock:
            if self._lost_reason is None:
                self._lost_reason = reason
            procs = list(self._procs.values())
            self._lost_event.set()
            self._stop_event.set()
        logger.warning("Consumer lease lost: %s", reason)
        for proc, pgid in procs:
            terminate_process_group(proc, pgid=pgid)

    def _open_connection_with_retry(self) -> sqlite3.Connection | None:
        """Open independent SQLite connection with bounded retries inside lease safety window."""
        if not self._jobs:
            return db_conn(
                db_path=self._db_path,
                store_dir=self._store_dir,
                busy_timeout_ms=int(HEARTBEAT_SQLITE_TIMEOUT_SECONDS * 1000),
                timeout=HEARTBEAT_SQLITE_TIMEOUT_SECONDS,
            )

        safety_deadline_ms = self._safety_deadline_ms()
        while not self._stop_event.is_set():
            pre_now_ms = int(self._now_ms_fn())
            rem_ms = safety_deadline_ms - pre_now_ms
            if rem_ms <= 0:
                self._trigger_loss(
                    f"Heartbeat safety deadline expired before connection open (rem_ms={rem_ms})"
                )
                return None

            clamped_busy_ms = max(
                1, min(int(HEARTBEAT_SQLITE_TIMEOUT_SECONDS * 1000), rem_ms)
            )
            clamped_timeout_s = max(0.001, clamped_busy_ms / 1000.0)
            try:
                return db_conn(
                    db_path=self._db_path,
                    store_dir=self._store_dir,
                    busy_timeout_ms=clamped_busy_ms,
                    timeout=clamped_timeout_s,
                )
            except sqlite3.Error as exc:
                if not _is_sqlite_lock_or_transient(exc):
                    self._trigger_loss(f"Heartbeat connection error: {exc}")
                    return None
                after_err_ms = int(self._now_ms_fn())
                rem_after = safety_deadline_ms - after_err_ms
                if rem_after <= 0:
                    self._trigger_loss(
                        f"Heartbeat exhausted safety window opening connection ({exc})"
                    )
                    return None
                sleep_s = min(
                    float(self._busy_retry_seconds), max(0.0, rem_after / 1000.0)
                )
                if self._stop_event.wait(sleep_s):
                    return None
            except Exception as exc:
                self._trigger_loss(f"Unexpected heartbeat connection failure: {exc}")
                return None
        return None

    def renew_once(self) -> bool:
        """Perform a synchronous lease renewal on an ephemeral independent SQLite connection."""
        if self._lost_event.is_set():
            return False
        hb_conn = self._open_connection_with_retry()
        if hb_conn is None:
            return False
        try:
            ok = renew_job_leases(
                hb_conn,
                jobs=self._jobs,
                worker_id=self._worker_id,
                lease_seconds=self._lease_seconds,
                safety_margin_seconds=self._safety_margin_seconds,
                busy_retry_seconds=self._busy_retry_seconds,
                now_ms_fn=self._now_ms_fn,
                stop_event=self._stop_event,
                on_lost=self._trigger_loss,
            )
            if ok and not self._stop_event.is_set():
                with self._lock:
                    self._renew_count += 1
            return ok
        except Exception as exc:
            self._trigger_loss(f"Unexpected heartbeat renewal failure: {exc}")
            return False
        finally:
            try:
                hb_conn.close()
            except Exception:
                pass

    def _loop(self) -> None:
        hb_conn: sqlite3.Connection | None = None
        try:
            hb_conn = self._open_connection_with_retry()
            if hb_conn is None:
                return
            while not self._stop_event.wait(self._heartbeat_seconds):
                if hb_conn is None:
                    hb_conn = self._open_connection_with_retry()
                    if hb_conn is None:
                        return
                ok = renew_job_leases(
                    hb_conn,
                    jobs=self._jobs,
                    worker_id=self._worker_id,
                    lease_seconds=self._lease_seconds,
                    safety_margin_seconds=self._safety_margin_seconds,
                    busy_retry_seconds=self._busy_retry_seconds,
                    now_ms_fn=self._now_ms_fn,
                    stop_event=self._stop_event,
                    on_lost=self._trigger_loss,
                )
                if not ok:
                    return
                if not self._stop_event.is_set():
                    with self._lock:
                        self._renew_count += 1
        except Exception as exc:
            self._trigger_loss(f"Unexpected heartbeat exception: {exc}")
        finally:
            if hb_conn is not None:
                try:
                    hb_conn.close()
                except Exception:
                    pass

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._loop,
            name=f"lease-hb-{self._worker_id}",
            daemon=True,
        )
        self._thread.start()

    def stop(self, timeout: float = 10.0) -> None:
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            self._thread = None

    def __enter__(self) -> LeaseHeartbeat:
        self.start()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.stop()
