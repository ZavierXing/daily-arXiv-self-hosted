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
from typing import Callable, Iterable

from consumer.config import HEARTBEAT_SQLITE_TIMEOUT_SECONDS
from consumer.queue import ClaimedJob
from storage.db import conn as db_conn

logger = logging.getLogger(__name__)


def _default_now_ms() -> int:
    return int(time.time() * 1000)


def _is_sqlite_lock_or_transient(exc: sqlite3.Error) -> bool:
    msg = str(exc).lower()
    return isinstance(exc, sqlite3.OperationalError) or "locked" in msg or "busy" in msg


def terminate_process_group(proc: subprocess.Popen[bytes] | subprocess.Popen[str]) -> None:
    """Terminate an external CLI process group and reap its status without hanging."""
    try:
        if proc.poll() is not None:
            return
    except Exception:
        return
    try:
        pgid = os.getpgid(proc.pid)
        os.killpg(pgid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    except Exception:
        try:
            proc.kill()
        except Exception:
            pass
    try:
        proc.wait(timeout=5.0)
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
        except sqlite3.OperationalError as exc:
            try:
                if hb_conn.in_transaction:
                    hb_conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            if not _is_sqlite_lock_or_transient(exc):
                if on_lost is not None:
                    on_lost(f"Heartbeat SQLite error before lock: {exc}")
                return False
            after_err_ms = int(now_ms_fn())
            rem_after = safety_deadline_ms - after_err_ms
            if rem_after <= 0:
                if on_lost is not None:
                    on_lost(
                        f"Heartbeat exhausted safety window waiting on busy lock ({exc})"
                    )
                return False
            sleep_s = min(float(busy_retry_seconds), max(0.0, rem_after / 1000.0))
            if stop_event is not None:
                if stop_event.wait(sleep_s):
                    return True
            else:
                time.sleep(sleep_s)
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
        except sqlite3.OperationalError as exc:
            try:
                if hb_conn.in_transaction:
                    hb_conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            after_err_ms = int(now_ms_fn())
            rem_after = safety_deadline_ms - after_err_ms
            if rem_after <= 0:
                if on_lost is not None:
                    on_lost(f"Heartbeat SQLite error during UPDATE: {exc}")
                return False
            sleep_s = min(float(busy_retry_seconds), max(0.0, rem_after / 1000.0))
            if stop_event is not None:
                if stop_event.wait(sleep_s):
                    return True
            else:
                time.sleep(sleep_s)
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
        self._procs: list[subprocess.Popen[bytes] | subprocess.Popen[str]] = []
        self._lost_event = threading.Event()
        self._lost_reason: str | None = None
        self._renew_count = 0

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

    def register_process(self, proc: subprocess.Popen[bytes] | subprocess.Popen[str]) -> None:
        with self._lock:
            self._procs.append(proc)
            already_lost = self._lost_event.is_set()
        if already_lost:
            terminate_process_group(proc)

    def _trigger_loss(self, reason: str) -> None:
        with self._lock:
            if self._lost_reason is None:
                self._lost_reason = reason
            procs = list(self._procs)
            self._lost_event.set()
            self._stop_event.set()
        logger.warning("Consumer lease lost: %s", reason)
        for p in procs:
            terminate_process_group(p)

    def renew_once(self) -> bool:
        """Perform a synchronous lease renewal on an ephemeral independent SQLite connection."""
        if self._lost_event.is_set():
            return False
        hb_conn = db_conn(
            db_path=self._db_path,
            store_dir=self._store_dir,
            busy_timeout_ms=int(HEARTBEAT_SQLITE_TIMEOUT_SECONDS * 1000),
            timeout=HEARTBEAT_SQLITE_TIMEOUT_SECONDS,
        )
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
        finally:
            hb_conn.close()

    def _loop(self) -> None:
        hb_conn = db_conn(
            db_path=self._db_path,
            store_dir=self._store_dir,
            busy_timeout_ms=int(HEARTBEAT_SQLITE_TIMEOUT_SECONDS * 1000),
            timeout=HEARTBEAT_SQLITE_TIMEOUT_SECONDS,
        )
        try:
            while not self._stop_event.wait(self._heartbeat_seconds):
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
            hb_conn.close()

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
