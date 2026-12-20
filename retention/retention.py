"""Retention engine: zero-write WAL dry-run, single-transaction cleanup, response GC, and rebuild handoff."""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import shutil
import sqlite3
import subprocess
import tempfile
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

from consumer.queue import (
    _ACCOUNT_INTAKE_DIR,
    _PRE_LAUNCH_ABORTS_DIR,
    _unlink_confined_account_intake_entries,
    _unlink_confined_proof_entries,
    recover_expired_leases_in_tx,
    recover_pending_account_outcomes_in_tx,
    supersede_obsolete_versions_in_tx,
    supersede_stale_profiles_in_tx,
)
from consumer.scheduler import reconcile_consumer_schedule
from producer.producer import DEFAULT_STAGING_TTL_HOURS, _parse_pos_int
from publisher.delivery import (
    DeliveryError,
    detect_active_manifest,
    prune_unreferenced_objects,
    sync_manifest_object_state,
    verify_manifest_objects,
)
from publisher.publisher import rebuild_all_from_db, validate_existing_managed_jsonl
from quality.storage import prune_unreferenced_repository_evidence
from storage.config import (
    capture_profile_snapshot,
    get_assets_dir,
    get_data_dir,
    get_db_path,
    get_object_grace_ms,
    get_store_dir,
)
from storage.db import (
    DatabaseNotInitializedError,
    conn as db_conn,
    copy_sqlite_snapshot_verified,
    read_tx,
    write_tx,
)
from storage.locks import (
    LockAcquisitionError,
    canonical_confined_relpath,
    file_lock,
    list_confined_files,
    stat_confined_file,
    unlink_confined_file,
)
logger = logging.getLogger(__name__)


class RetentionSchemaError(RuntimeError):
    """Raised when the live store schema is unsafe for destructive retention."""

DEFAULT_RETENTION_DAYS = 365
_LLM_RESPONSES_DIR = "llm_responses"
_RETENTION_RESUME_UNIT = "arxiv-retention-resume"
_RETENTION_RESUME_ENV = "ARXIV_RETENTION_RESUME"
_RETENTION_SKIP_CONSUMER_ENV = "ARXIV_RETENTION_SKIP_CONSUMER_RECONCILE"
_RESUME_COMMAND_TIMEOUT_SECONDS = 10.0


def _retention_retry_unit_base(store_dir: Path) -> str:
    token = hashlib.sha256(str(store_dir.resolve()).encode("utf-8")).hexdigest()[:8]
    return f"{_RETENTION_RESUME_UNIT}-{token}"


def _is_canonical_retention_target(store_dir: Path, db_path: Path) -> bool:
    canonical_store = get_store_dir(None)
    canonical_db = get_db_path(db_path=None, store_dir=canonical_store)
    return store_dir == canonical_store and db_path == canonical_db
# Cover short concurrent WAL commits with a bounded retry window; a writer that
# never pauses still fails closed instead of reading a torn snapshot.
_DRY_RUN_COPY_MAX_ATTEMPTS = 20

_CANDIDATES_CTE_SQL = """
WITH effective AS (
    SELECT
        p.arxiv_id,
        p.paper_date,
        MAX(
            p.paper_date,
            date(p.latest_version_first_seen_at / 1000, 'unixepoch')
        ) AS effective_date
    FROM papers p
)
SELECT e.arxiv_id, e.paper_date
FROM effective e
WHERE e.effective_date < :cutoff_date
  AND NOT EXISTS (
      SELECT 1 FROM marks m WHERE m.id = e.arxiv_id
  )
  AND NOT EXISTS (
      SELECT 1 FROM staging_papers sp
      WHERE sp.arxiv_id = e.arxiv_id
        AND sp.source_fetched_at >= :staging_cutoff_ms
  )
  AND NOT EXISTS (
      SELECT 1 FROM review_inflight ri
      WHERE ri.arxiv_id = e.arxiv_id
        AND ri.expires_at >= :now_ms
  )
  AND NOT EXISTS (
      SELECT 1 FROM analysis_jobs aj
      WHERE aj.arxiv_id = e.arxiv_id
        AND aj.status = 'PROCESSING'
        AND (aj.lease_until IS NULL OR aj.lease_until >= :now_ms)
  )
""".strip()


def _copy_recovery_inputs(store_dir: Path, snapshot_dir: Path) -> None:
    """Copy eligible confined recovery records so the dry run replays what live would."""
    for name in (_ACCOUNT_INTAKE_DIR, _PRE_LAUNCH_ABORTS_DIR):
        try:
            names = list_confined_files(store_dir, name, suffix=".json")
        except (FileNotFoundError, NotADirectoryError, OSError, ValueError):
            continue
        if not names:
            continue
        dest_root = snapshot_dir / name
        dest_root.mkdir(parents=True, exist_ok=True, mode=0o700)
        for rel_name in names:
            rel_path = Path(rel_name)
            dest = dest_root / rel_path
            dest.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            try:
                shutil.copy2(store_dir / name / rel_path, dest)
            except FileNotFoundError:
                # A writer may rename the file between listing and copying.
                continue


def _apply_pre_candidate_recovery(
    c: sqlite3.Connection,
    *,
    now_ms: int,
    current_profile: str,
    store_dir: Path,
) -> list[tuple[Path, str]]:
    """Apply the live pre-candidate supersede/lease projection to a connection."""
    supersede_stale_profiles_in_tx(c, current_profile=current_profile)
    supersede_obsolete_versions_in_tx(c)
    _, to_unlink = recover_expired_leases_in_tx(
        c,
        current_profile=current_profile,
        now_ms=now_ms,
        store_dir=store_dir,
    )
    c.execute("DELETE FROM review_inflight WHERE expires_at < ?", (now_ms,))
    return to_unlink


def _default_now_ms() -> int:
    return int(time.time() * 1000)


def _parse_bool_env(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    val = raw.strip().lower()
    if val in ("1", "true", "yes", "on"):
        return True
    if val in ("0", "false", "no", "off"):
        return False
    raise ValueError(f"Invalid boolean value for {name}={raw!r}")


def _is_within(path: Path, base: Path) -> bool:
    try:
        path.relative_to(base)
        return True
    except ValueError:
        return False


def _dry_run_tempdir(store_dir: Path) -> tempfile.TemporaryDirectory[str]:
    """Create a private temp dir that is provably outside the resolved store directory."""
    store_resolved = store_dir.resolve()
    candidates: list[Path] = []
    for raw in (os.environ.get("TMPDIR"), "/tmp", "/var/tmp"):
        if raw:
            candidates.append(Path(raw))
    for base in candidates:
        try:
            base_resolved = base.resolve()
        except OSError:
            continue
        if not base_resolved.is_dir():
            continue
        if base_resolved == store_resolved or _is_within(base_resolved, store_resolved):
            continue
        try:
            return tempfile.TemporaryDirectory(
                prefix="arxiv-retention-dry-", dir=str(base_resolved)
            )
        except OSError:
            continue
    raise RuntimeError(
        f"Unable to create a retention dry-run temp directory outside store {store_resolved}"
    )


def _run_dry_run(
    *,
    db_path: Path,
    store_dir: Path,
    cutoff_date: str,
    now_ms: int,
    staging_ttl_hours: int,
    current_profile: str,
) -> tuple[int, dict[str, Any]]:
    """Evaluate retention candidates on an isolated snapshot without touching store_dir."""
    staging_cutoff_ms = int(now_ms) - int(staging_ttl_hours) * 3600 * 1000
    with _dry_run_tempdir(store_dir) as td:
        tmp_db = copy_sqlite_snapshot_verified(
            db_path, td, max_attempts=_DRY_RUN_COPY_MAX_ATTEMPTS
        )
        ro_uri = tmp_db.as_uri() + "?mode=ro"
        ro_conn = sqlite3.connect(ro_uri, uri=True, timeout=5.0)
        ro_conn.row_factory = sqlite3.Row
        mem_conn = sqlite3.connect(":memory:")
        mem_conn.row_factory = sqlite3.Row
        try:
            # Project the live pre-candidate recovery onto the in-memory copy so the
            # dry run reports the same candidate set the live transaction would delete.
            ro_conn.backup(mem_conn)
            _copy_recovery_inputs(store_dir, Path(td))
            with mem_conn:
                replayed_intake: list[str] = []
                recover_pending_account_outcomes_in_tx(
                    mem_conn,
                    now_ms=now_ms,
                    expired_only=True,
                    store_dir=Path(td),
                    replayed_files_out=replayed_intake,
                )
                for rel_name in replayed_intake:
                    try:
                        (Path(td) / _ACCOUNT_INTAKE_DIR / rel_name).unlink()
                    except OSError:
                        pass
                _apply_pre_candidate_recovery(
                    mem_conn,
                    now_ms=now_ms,
                    current_profile=current_profile,
                    store_dir=Path(td),
                )
            rows = mem_conn.execute(
                f"{_CANDIDATES_CTE_SQL} ORDER BY e.paper_date ASC, e.arxiv_id ASC",
                {
                    "cutoff_date": cutoff_date,
                    "staging_cutoff_ms": staging_cutoff_ms,
                    "now_ms": int(now_ms),
                },
            ).fetchall()
            candidate_ids = [str(r["arxiv_id"]) for r in rows]
        finally:
            mem_conn.close()
            ro_conn.close()

    report = {
        "dry_run": True,
        "cutoff_date": cutoff_date,
        "candidate_count": len(candidate_ids),
        "candidate_ids": candidate_ids,
    }
    return 0, report


def drain_response_gc_queue(
    c: sqlite3.Connection,
    store_dir: str | os.PathLike[str],
) -> int:
    """Delete queued response files strictly confined inside store_dir/llm_responses/."""
    rows = c.execute(
        "SELECT response_path FROM response_gc_queue ORDER BY enqueued_at ASC, response_path ASC"
    ).fetchall()
    removed = 0
    with write_tx(c):
        references: set[str] = set()
        for ref_row in c.execute(
            "SELECT response_path FROM llm_attempts WHERE response_path IS NOT NULL"
        ).fetchall():
            raw_ref = str(ref_row["response_path"] or "")
            references.add(raw_ref)
            try:
                references.add(canonical_confined_relpath(raw_ref))
            except ValueError:
                continue
        for row in rows:
            raw_path = str(row["response_path"] or "")
            try:
                rel_path = canonical_confined_relpath(raw_path)
            except ValueError as exc:
                logger.warning(
                    "Dropping unsafe response_gc_queue path %r: %s", raw_path, exc
                )
                c.execute(
                    "DELETE FROM response_gc_queue WHERE response_path = ?",
                    (raw_path,),
                )
                continue
            if raw_path in references or rel_path in references:
                logger.info(
                    "Dropping stale response_gc_queue row with live reference: %r",
                    raw_path,
                )
                c.execute(
                    "DELETE FROM response_gc_queue WHERE response_path = ?",
                    (raw_path,),
                )
                if rel_path != raw_path:
                    c.execute(
                        "DELETE FROM response_gc_queue WHERE response_path = ?",
                        (rel_path,),
                    )
                continue
            try:
                unlinked = unlink_confined_file(
                    store_dir, _LLM_RESPONSES_DIR, rel_path
                )
            except (ValueError, NotADirectoryError) as exc:
                logger.warning(
                    "Dropping unsafe response_gc_queue path %r: %s", raw_path, exc
                )
                c.execute(
                    "DELETE FROM response_gc_queue WHERE response_path = ?",
                    (raw_path,),
                )
                if rel_path != raw_path:
                    c.execute(
                        "DELETE FROM response_gc_queue WHERE response_path = ?",
                        (rel_path,),
                    )
                continue
            except OSError as exc:
                logger.warning("Failed to unlink queued response %r: %s", raw_path, exc)
                continue
            if unlinked:
                removed += 1
            c.execute(
                "DELETE FROM response_gc_queue WHERE response_path = ?",
                (raw_path,),
            )
            if rel_path != raw_path:
                c.execute(
                    "DELETE FROM response_gc_queue WHERE response_path = ?",
                    (rel_path,),
                )
    return removed


def _purge_orphan_responses(
    c: sqlite3.Connection,
    store_dir: Path,
    *,
    now_ms: int,
    retention_days: int,
) -> int:
    """Remove unreferenced regular files inside llm_responses/ older than retention_days."""
    try:
        rel_files = list_confined_files(
            store_dir,
            _LLM_RESPONSES_DIR,
            recursive=True,
            include_hidden=True,
        )
    except Exception as exc:
        logger.warning("Failed listing %s for orphan cleanup: %s", _LLM_RESPONSES_DIR, exc)
        return 0
    if not rel_files:
        return 0

    with read_tx(c):
        queued: set[str] = set()
        for queue_row in c.execute("SELECT response_path FROM response_gc_queue").fetchall():
            raw_path = str(queue_row["response_path"] or "")
            queued.add(raw_path)
            try:
                queued.add(canonical_confined_relpath(raw_path))
            except ValueError:
                continue

    cutoff_ns = (int(now_ms) - int(retention_days) * 86400 * 1000) * 1_000_000
    old_candidates: list[str] = []
    for rel_path in rel_files:
        try:
            canonical_confined_relpath(rel_path, strip=False)
        except ValueError:
            continue
        if rel_path in queued:
            continue
        try:
            st = stat_confined_file(
                store_dir,
                _LLM_RESPONSES_DIR,
                rel_path,
                preserve_whitespace=True,
            )
        except (ValueError, NotADirectoryError):
            continue
        if st is None or int(st.st_mtime_ns) >= cutoff_ns:
            continue
        old_candidates.append(rel_path)
    if not old_candidates:
        return 0

    removed = 0
    with write_tx(c):
        references: set[str] = set()
        for ref_row in c.execute(
            "SELECT response_path FROM llm_attempts WHERE response_path IS NOT NULL"
        ).fetchall():
            raw_ref = str(ref_row["response_path"] or "")
            references.add(raw_ref)
            try:
                references.add(canonical_confined_relpath(raw_ref))
            except ValueError:
                continue
        for rel_path in old_candidates:
            if rel_path in references:
                continue
            try:
                st = stat_confined_file(
                    store_dir,
                    _LLM_RESPONSES_DIR,
                    rel_path,
                    preserve_whitespace=True,
                )
            except (ValueError, NotADirectoryError):
                continue
            if st is None or int(st.st_mtime_ns) >= cutoff_ns:
                continue
            try:
                if unlink_confined_file(
                    store_dir,
                    _LLM_RESPONSES_DIR,
                    rel_path,
                    preserve_whitespace=True,
                ):
                    removed += 1
            except (ValueError, NotADirectoryError):
                continue
            except OSError as exc:
                logger.warning("Failed removing orphan response %r: %s", rel_path, exc)
    return removed


def _record_retention_run(
    c: sqlite3.Connection,
    *,
    run_id: str,
    started_at: int,
    finished_at: int | None,
    cutoff_date: str,
    deleted_papers: int = 0,
    rebuilt_files: int = 0,
    status: str,
    error: str | None = None,
) -> None:
    c.execute(
        """INSERT INTO retention_runs (
               run_id, started_at, finished_at, cutoff_date,
               deleted_papers, rebuilt_files, status, error
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            run_id,
            int(started_at),
            int(finished_at) if finished_at is not None else None,
            cutoff_date,
            int(deleted_papers),
            int(rebuilt_files),
            status,
            error,
        ),
    )


def _schedule_retention_resume_locked(
    run_cmd: Callable[..., Any],
    *,
    store_dir: Path,
    db_path: Path,
    data_dir: Path,
    assets_dir: Path,
    dry_run: bool,
    retention_days: int,
    staging_ttl_hours: int,
) -> None:
    inside_resume = os.environ.get(_RETENTION_RESUME_ENV) == "1"
    repo_root = Path(__file__).resolve().parent.parent
    retry_command = [
        str(repo_root / "scripts" / "check-env.sh"),
        "--set",
        f"ARXIV_STORE_DIR={store_dir}",
        "--set",
        f"DATA_DIR={data_dir}",
        "--set",
        f"ASSETS_DIR={assets_dir}",
        "--set",
        f"RETENTION_DAYS={retention_days}",
        "--set",
        f"STAGING_TTL_HOURS={staging_ttl_hours}",
    ]
    if not _is_canonical_retention_target(store_dir, db_path):
        retry_command.extend(["--set", f"{_RETENTION_SKIP_CONSUMER_ENV}=1"])
    retry_command.extend(
        [
            str(repo_root / "scripts" / "retention-wrapper.sh"),
            "--store-dir",
            str(store_dir),
            "--db-path",
            str(db_path),
            "--data-dir",
            str(data_dir),
            "--assets-dir",
            str(assets_dir),
            "--dry-run" if dry_run else "--live",
        ]
    )

    def _run(cmd: list[str], label: str, *, warn_on_failure: bool) -> None:
        try:
            proc = run_cmd(
                cmd,
                capture_output=True,
                text=True,
                check=False,
                timeout=_RESUME_COMMAND_TIMEOUT_SECONDS,
            )
        except Exception as exc:
            logger.warning("Exception %s: %s", label, exc)
            return
        if warn_on_failure and getattr(proc, "returncode", 0) != 0:
            detail = (
                getattr(proc, "stderr", "") or getattr(proc, "stdout", "") or ""
            ).strip()
            logger.warning("Failed %s: %s", label, detail)

    store_retry_unit = _retention_retry_unit_base(store_dir)

    # Clear every pending timer for this store before arming exactly one retry.
    store_timer_units: list[str] = []
    try:
        list_proc = run_cmd(
            [
                "systemctl",
                "--user",
                "list-units",
                "--all",
                "--plain",
                "--no-legend",
                f"{store_retry_unit}*.timer",
            ],
            capture_output=True,
            text=True,
            check=False,
            timeout=_RESUME_COMMAND_TIMEOUT_SECONDS,
        )
        if getattr(list_proc, "returncode", 1) == 0:
            for line in (getattr(list_proc, "stdout", "") or "").splitlines():
                fields = line.split()
                if (
                    fields
                    and fields[0].startswith(store_retry_unit)
                    and fields[0].endswith(".timer")
                ):
                    store_timer_units.append(fields[0])
    except Exception as exc:
        logger.warning("Could not enumerate retention retry timers: %s", exc)
    base_timer = f"{store_retry_unit}.timer"
    if base_timer not in store_timer_units:
        store_timer_units.append(base_timer)
    for unit in store_timer_units:
        for action in ("stop", "reset-failed"):
            _run(
                ["systemctl", "--user", action, unit],
                f"{action} {unit}",
                warn_on_failure=False,
            )

    preserve_active_base = inside_resume
    if not inside_resume:
        try:
            active_proc = run_cmd(
                [
                    "systemctl",
                    "--user",
                    "show",
                    f"{store_retry_unit}.service",
                    "-p",
                    "ActiveState",
                    "--value",
                ],
                capture_output=True,
                text=True,
                check=False,
                timeout=_RESUME_COMMAND_TIMEOUT_SECONDS,
            )
            active_state = str(getattr(active_proc, "stdout", "") or "").strip()
            active_rc = int(getattr(active_proc, "returncode", 1))
            preserve_active_base = active_rc != 0 or active_state not in (
                "inactive",
                "failed",
                "",
            )
        except Exception as exc:
            logger.warning("Could not check active retention retry: %s", exc)
            preserve_active_base = True

    if not preserve_active_base:
        for action in ("stop", "reset-failed"):
            _run(
                ["systemctl", "--user", action, f"{store_retry_unit}.service"],
                f"{action} {store_retry_unit}.service",
                warn_on_failure=False,
            )

    use_suffix = inside_resume or preserve_active_base
    unit_base = (
        f"{store_retry_unit}-{uuid.uuid4().hex[:8]}"
        if use_suffix
        else store_retry_unit
    )
    timer_unit = f"{unit_base}.timer"

    _run(
        [
            "systemd-run",
            "--user",
            "--on-active=600s",
            f"--unit={unit_base}",
            "--timer-property=AccuracySec=1s",
            "--service-type=oneshot",
            "--property=TimeoutStartSec=6h",
            f"--setenv={_RETENTION_RESUME_ENV}=1",
            "--collect",
            *retry_command,
        ],
        f"schedule {timer_unit}",
        warn_on_failure=True,
    )


def _schedule_retention_resume(
    run_cmd: Callable[..., Any],
    *,
    store_dir: Path,
    db_path: Path,
    data_dir: Path,
    assets_dir: Path,
    dry_run: bool,
    retention_days: int,
    staging_ttl_hours: int,
) -> None:
    try:
        with file_lock(
            "retention-resume",
            store_dir=store_dir,
            timeout=_RESUME_COMMAND_TIMEOUT_SECONDS,
        ):
            _schedule_retention_resume_locked(
                run_cmd,
                store_dir=store_dir,
                db_path=db_path,
                data_dir=data_dir,
                assets_dir=assets_dir,
                dry_run=dry_run,
                retention_days=retention_days,
                staging_ttl_hours=staging_ttl_hours,
            )
    except LockAcquisitionError as exc:
        logger.warning("Could not serialize retention retry scheduling: %s", exc)


def run_retention(
    *,
    db_path: str | os.PathLike[str] | None = None,
    store_dir: str | os.PathLike[str] | None = None,
    data_dir: str | os.PathLike[str] | None = None,
    assets_dir: str | os.PathLike[str] | None = None,
    dry_run: bool | None = None,
    retention_days: int | None = None,
    staging_ttl_hours: int | None = None,
    current_profile: str | None = None,
    object_grace_ms: int | None = None,
    run_cmd: Callable[..., Any] = subprocess.run,
    now_ms_fn: Callable[[], int] = _default_now_ms,
) -> tuple[int, dict[str, Any]]:
    """Run retention dry-run or live cleanup, returning (exit_code, report_dict)."""
    resolved_store_dir = get_store_dir(store_dir)
    resolved_db_path = get_db_path(db_path=db_path, store_dir=resolved_store_dir)
    resolved_data_dir = get_data_dir(data_dir)
    resolved_assets_dir = get_assets_dir(assets_dir)
    if object_grace_ms is not None:
        if (
            isinstance(object_grace_ms, bool)
            or not isinstance(object_grace_ms, int)
            or object_grace_ms < 0
        ):
            raise ValueError("object_grace_ms must be a non-negative integer")
        eff_object_grace_ms = int(object_grace_ms)
    else:
        eff_object_grace_ms = get_object_grace_ms()

    eff_dry_run = (
        bool(dry_run)
        if dry_run is not None
        else _parse_bool_env("CLEANUP_DRY_RUN", True)
    )
    eff_retention_days = (
        int(retention_days)
        if retention_days is not None
        else _parse_pos_int("RETENTION_DAYS", DEFAULT_RETENTION_DAYS)
    )
    eff_staging_ttl = (
        int(staging_ttl_hours)
        if staging_ttl_hours is not None
        else _parse_pos_int("STAGING_TTL_HOURS", DEFAULT_STAGING_TTL_HOURS)
    )

    now_ms = int(now_ms_fn())
    cutoff_date = (
        datetime.fromtimestamp(now_ms / 1000.0, tz=timezone.utc).date()
        - timedelta(days=eff_retention_days)
    ).isoformat()

    eff_profile = (
        current_profile
        if current_profile is not None
        else capture_profile_snapshot().analysis_profile
    )

    if eff_dry_run:
        try:
            return _run_dry_run(
                db_path=resolved_db_path,
                store_dir=resolved_store_dir,
                cutoff_date=cutoff_date,
                now_ms=now_ms,
                staging_ttl_hours=eff_staging_ttl,
                current_profile=eff_profile,
            )
        except Exception as exc:
            logger.error("Retention dry-run failed: %s", exc)
            return 1, {"dry_run": True, "cutoff_date": cutoff_date, "error": str(exc)}

    try:
        c = db_conn(db_path=resolved_db_path, store_dir=resolved_store_dir)
    except (DatabaseNotInitializedError, sqlite3.Error) as exc:
        err_msg = f"Refusing live retention: store is not initialized at the target schema: {exc}"
        logger.error(err_msg)
        return 2, {"dry_run": False, "status": "failed", "error": err_msg}

    run_id = f"ret-{now_ms}-{uuid.uuid4().hex[:8]}"
    replayed_intake: list[str] = []
    proof_to_unlink: list[tuple[Path, str]] = []
    deleted_papers = 0
    rebuilt_files = 0
    gc_removed = 0
    orphans_removed = 0

    try:
        fk_rows = c.execute("PRAGMA foreign_key_list(marks)").fetchall()
        if fk_rows:
            err_msg = "Refusing live retention: marks table unexpectedly has foreign keys"
            logger.error(err_msg)
            return 2, {"dry_run": False, "status": "failed", "error": err_msg}

        try:
            with file_lock("producer", store_dir=resolved_store_dir, blocking=False):
                with file_lock("publish", store_dir=resolved_store_dir):
                    try:
                        file_list_path = resolved_assets_dir / "file-list.txt"
                        active_manifest = detect_active_manifest(file_list_path)
                        if active_manifest.format == "digest":
                            verify_manifest_objects(
                                resolved_data_dir, active_manifest.digest
                            )
                        else:
                            validate_existing_managed_jsonl(resolved_data_dir)
                        lock_now_ms = int(now_ms_fn())
                        sync_manifest_object_state(
                            c,
                            data_dir=resolved_data_dir,
                            file_list_path=file_list_path,
                            active=active_manifest,
                            now_ms=lock_now_ms,
                        )
                    except Exception as exc:
                        err_msg = f"Managed JSONL pre-delete validation failed: {exc}"
                        logger.error(err_msg)
                        with write_tx(c):
                            _record_retention_run(
                                c,
                                run_id=run_id,
                                started_at=now_ms,
                                finished_at=int(now_ms_fn()),
                                cutoff_date=cutoff_date,
                                status="failed",
                                error=err_msg[:500],
                            )
                        return 3, {
                            "dry_run": False,
                            "run_id": run_id,
                            "status": "failed",
                            "error": err_msg,
                        }

                    gc_removed += drain_response_gc_queue(c, resolved_store_dir)
                    staging_cutoff_ms = int(now_ms) - int(eff_staging_ttl) * 3600 * 1000
                    needs_rebuild = False
                    with write_tx(c):
                        if c.execute("PRAGMA foreign_key_list(marks)").fetchall():
                            raise RetentionSchemaError(
                                "Refusing live retention: marks table unexpectedly has foreign keys"
                            )
                        recover_pending_account_outcomes_in_tx(
                            c,
                            now_ms=now_ms,
                            expired_only=True,
                            store_dir=resolved_store_dir,
                            replayed_files_out=replayed_intake,
                        )
                        proof_to_unlink = _apply_pre_candidate_recovery(
                            c,
                            now_ms=now_ms,
                            current_profile=eff_profile,
                            store_dir=resolved_store_dir,
                        )

                        c.execute("DROP TABLE IF EXISTS temp.expired_candidates")
                        c.execute(
                            """CREATE TEMP TABLE expired_candidates (
                                   arxiv_id   TEXT PRIMARY KEY,
                                   paper_date TEXT NOT NULL
                               )"""
                        )
                        c.execute(
                            f"""INSERT INTO temp.expired_candidates (arxiv_id, paper_date)
                                {_CANDIDATES_CTE_SQL}""",
                            {
                                "cutoff_date": cutoff_date,
                                "staging_cutoff_ms": staging_cutoff_ms,
                                "now_ms": now_ms,
                            },
                        )
                        candidate_count = int(
                            c.execute(
                                "SELECT COUNT(*) FROM temp.expired_candidates"
                            ).fetchone()[0]
                        )

                        candidate_paths: set[str] = set()
                        for path_row in c.execute(
                            """SELECT DISTINCT response_path FROM llm_attempts
                               WHERE response_path IS NOT NULL
                                 AND TRIM(response_path) <> ''
                                 AND arxiv_id IN (SELECT arxiv_id FROM temp.expired_candidates)"""
                        ).fetchall():
                            try:
                                candidate_paths.add(
                                    canonical_confined_relpath(str(path_row["response_path"]))
                                )
                            except ValueError:
                                continue
                        outside_paths: set[str] = set()
                        for path_row in c.execute(
                            """SELECT DISTINCT response_path FROM llm_attempts
                               WHERE response_path IS NOT NULL
                                 AND TRIM(response_path) <> ''
                                 AND arxiv_id NOT IN (SELECT arxiv_id FROM temp.expired_candidates)"""
                        ).fetchall():
                            try:
                                outside_paths.add(
                                    canonical_confined_relpath(str(path_row["response_path"]))
                                )
                            except ValueError:
                                continue
                        for rel_path in sorted(candidate_paths - outside_paths):
                            c.execute(
                                """INSERT OR IGNORE INTO response_gc_queue (response_path, enqueued_at)
                                   VALUES (?, ?)""",
                                (rel_path, now_ms),
                            )

                        pend_row = c.execute(
                            "SELECT value FROM schema_meta WHERE key = 'publisher_rebuild_pending'"
                        ).fetchone()
                        needs_rebuild = (
                            pend_row is not None
                            and str(pend_row["value"]).strip().lower() in ("1", "true", "yes")
                        )
                        if candidate_count > 0:
                            needs_rebuild = True
                            c.execute(
                                """INSERT INTO schema_meta (key, value)
                                   VALUES ('publisher_rebuild_pending', '1')
                                   ON CONFLICT(key) DO UPDATE SET value = '1'"""
                            )
                            c.execute(
                                """INSERT INTO publisher_dirty_dates (paper_date, updated_at)
                                   SELECT DISTINCT paper_date, ?
                                   FROM temp.expired_candidates
                                   WHERE true
                                   ON CONFLICT(paper_date) DO UPDATE SET
                                       updated_at = MAX(
                                           excluded.updated_at,
                                           publisher_dirty_dates.updated_at + 1
                                       )""",
                                (now_ms,),
                            )

                        c.execute(
                            "DELETE FROM analysis_results WHERE arxiv_id IN (SELECT arxiv_id FROM temp.expired_candidates)"
                        )
                        c.execute(
                            "DELETE FROM paper_versions WHERE arxiv_id IN (SELECT arxiv_id FROM temp.expired_candidates)"
                        )
                        c.execute(
                            "DELETE FROM analysis_jobs WHERE arxiv_id IN (SELECT arxiv_id FROM temp.expired_candidates)"
                        )
                        c.execute(
                            "DELETE FROM llm_attempts WHERE arxiv_id IN (SELECT arxiv_id FROM temp.expired_candidates)"
                        )
                        c.execute(
                            "DELETE FROM staging_papers WHERE arxiv_id IN (SELECT arxiv_id FROM temp.expired_candidates)"
                        )
                        c.execute(
                            "DELETE FROM review_inflight WHERE arxiv_id IN (SELECT arxiv_id FROM temp.expired_candidates)"
                        )
                        c.execute(
                            "DELETE FROM reviews WHERE id IN (SELECT arxiv_id FROM temp.expired_candidates)"
                        )
                        deleted_papers = int(
                            c.execute(
                                "DELETE FROM papers WHERE arxiv_id IN (SELECT arxiv_id FROM temp.expired_candidates)"
                            ).rowcount
                            or 0
                        )
                        if deleted_papers != candidate_count:
                            raise RuntimeError(
                                f"Retention audit mismatch: deleted_papers={deleted_papers} != candidate_count={candidate_count}"
                            )
                        prune_unreferenced_repository_evidence(c)
                        for tbl, col in (
                            ("paper_versions", "arxiv_id"),
                            ("analysis_results", "arxiv_id"),
                            ("analysis_jobs", "arxiv_id"),
                            ("llm_attempts", "arxiv_id"),
                            ("staging_papers", "arxiv_id"),
                            ("review_inflight", "arxiv_id"),
                            ("reviews", "id"),
                            ("quality_arxiv_metadata_observations", "arxiv_id"),
                            ("quality_arxiv_metadata_attempts", "arxiv_id"),
                            ("quality_repository_declarations", "arxiv_id"),
                            ("quality_repository_associations", "arxiv_id"),
                            ("quality_citation_observations", "arxiv_id"),
                            ("quality_citation_attempts", "arxiv_id"),
                            ("quality_identity_observations", "arxiv_id"),
                            ("quality_identity_resolutions", "arxiv_id"),
                            ("quality_identity_candidate_attempts", "arxiv_id"),
                            ("quality_authorization_members", "arxiv_id"),
                        ):
                            rem = int(
                                c.execute(
                                    f"SELECT COUNT(*) FROM {tbl} WHERE {col} IN (SELECT arxiv_id FROM temp.expired_candidates)"
                                ).fetchone()[0]
                            )
                            if rem != 0:
                                raise RuntimeError(
                                    f"Retention audit failed: {rem} residual row(s) in {tbl}"
                                )

                        _record_retention_run(
                            c,
                            run_id=run_id,
                            started_at=now_ms,
                            finished_at=None if needs_rebuild else int(now_ms_fn()),
                            cutoff_date=cutoff_date,
                            deleted_papers=deleted_papers,
                            rebuilt_files=0,
                            status="pending_rebuild" if needs_rebuild else "ok",
                            error=None,
                        )
                        c.execute("DROP TABLE temp.expired_candidates")

                    if replayed_intake:
                        _unlink_confined_account_intake_entries(resolved_store_dir, replayed_intake)
                    if proof_to_unlink:
                        _unlink_confined_proof_entries(proof_to_unlink)

                    if needs_rebuild:
                        try:
                            rebuild_start_mono = time.monotonic()
                            rebuild_now_ms = int(now_ms_fn())
                            rep = rebuild_all_from_db(
                                c,
                                db_path=resolved_db_path,
                                store_dir=resolved_store_dir,
                                data_dir=resolved_data_dir,
                                assets_dir=resolved_assets_dir,
                                assume_locked=True,
                                now_ms=rebuild_now_ms,
                                operation_start_mono=rebuild_start_mono,
                            )
                        except Exception as exc:
                            err_msg = f"Publisher rebuild failed after retention commit: {exc}"
                            logger.error(err_msg)
                            with write_tx(c):
                                c.execute(
                                    """UPDATE retention_runs
                                       SET status='failed', error=?, finished_at=?
                                       WHERE run_id=?""",
                                    (err_msg[:500], int(now_ms_fn()), run_id),
                                )
                            return 1, {
                                "dry_run": False,
                                "run_id": run_id,
                                "cutoff_date": cutoff_date,
                                "status": "failed",
                                "error": err_msg,
                                "deleted_papers": deleted_papers,
                                "rebuilt_files": 0,
                                "gc_removed": gc_removed,
                                "orphans_removed": orphans_removed,
                            }
                        rebuilt_files = len(rep.dates_written)
                        with write_tx(c):
                            c.execute(
                                """UPDATE retention_runs
                                   SET status='ok', rebuilt_files=?, finished_at=?
                                   WHERE run_id=?""",
                                (rebuilt_files, int(now_ms_fn()), run_id),
                            )

                    gc_removed += drain_response_gc_queue(c, resolved_store_dir)
                    orphans_removed = _purge_orphan_responses(
                        c,
                        resolved_store_dir,
                        now_ms=now_ms,
                        retention_days=eff_retention_days,
                    )
                    try:
                        prune_now_ms = int(now_ms_fn())
                        prune_unreferenced_objects(
                            c,
                            data_dir=resolved_data_dir,
                            file_list_path=resolved_assets_dir / "file-list.txt",
                            now_ms=prune_now_ms,
                            grace_ms=eff_object_grace_ms,
                        )
                    except DeliveryError as exc:
                        logger.error("Publication object pruning failed: %s", exc)
                        raise
        except LockAcquisitionError as exc:
            logger.info("Retention skipped because business lock is busy: %s", exc)
            result: dict[str, Any] = {
                "dry_run": False,
                "run_id": run_id,
                "cutoff_date": cutoff_date,
                "status": "skipped",
            }
            try:
                with write_tx(c):
                    _record_retention_run(
                        c,
                        run_id=run_id,
                        started_at=now_ms,
                        finished_at=int(now_ms_fn()),
                        cutoff_date=cutoff_date,
                        status="skipped",
                        error=str(exc)[:500],
                    )
            except sqlite3.Error as audit_exc:
                result["audit_error"] = str(audit_exc)
                logger.warning(
                    "Failed to record skipped retention audit: %s", audit_exc
                )
            _schedule_retention_resume(
                run_cmd,
                store_dir=resolved_store_dir,
                db_path=resolved_db_path,
                data_dir=resolved_data_dir,
                assets_dir=resolved_assets_dir,
                dry_run=eff_dry_run,
                retention_days=eff_retention_days,
                staging_ttl_hours=eff_staging_ttl,
            )
            return 0, result
        except RetentionSchemaError as exc:
            err_msg = str(exc)
            logger.error(err_msg)
            return 2, {
                "dry_run": False,
                "run_id": run_id,
                "status": "failed",
                "error": err_msg,
            }
    finally:
        c.close()

    if (
        os.environ.get(_RETENTION_SKIP_CONSUMER_ENV) != "1"
        and _is_canonical_retention_target(resolved_store_dir, resolved_db_path)
    ):
        try:
            reconcile_consumer_schedule(
                db_path=resolved_db_path,
                store_dir=resolved_store_dir,
                now_ms_fn=now_ms_fn,
                run_cmd=run_cmd,
            )
        except LockAcquisitionError as exc:
            logger.warning(
                "Deferring consumer schedule reconcile after retention: %s", exc
            )
    else:
        logger.info(
            "Skipping consumer schedule reconcile for this retention run (%s)",
            resolved_store_dir,
        )
    return 0, {
        "dry_run": False,
        "run_id": run_id,
        "cutoff_date": cutoff_date,
        "status": "ok",
        "deleted_papers": deleted_papers,
        "rebuilt_files": rebuilt_files,
        "gc_removed": gc_removed,
        "orphans_removed": orphans_removed,
    }


def main(
    argv: list[str] | None = None,
    *,
    run_cmd: Callable[..., Any] = subprocess.run,
    now_ms_fn: Callable[[], int] = _default_now_ms,
) -> int:
    ap = argparse.ArgumentParser(description="Run retention cleanup or zero-write dry-run")
    mode_grp = ap.add_mutually_exclusive_group()
    mode_grp.add_argument("--dry-run", action="store_true", help="Run zero-write WAL dry-run")
    mode_grp.add_argument("--live", action="store_true", help="Run live retention cleanup")
    ap.add_argument("--db-path", default=None, help="Path to store.sqlite3")
    ap.add_argument("--store-dir", default=None, help="Path to ARXIV_STORE_DIR")
    ap.add_argument("--data-dir", default=None, help="Path to data directory")
    ap.add_argument("--assets-dir", default=None, help="Path to assets directory")
    args = ap.parse_args(argv)

    dry_override: bool | None = None
    if args.dry_run:
        dry_override = True
    elif args.live:
        dry_override = False

    rc, report = run_retention(
        db_path=args.db_path,
        store_dir=args.store_dir,
        data_dir=args.data_dir,
        assets_dir=args.assets_dir,
        dry_run=dry_override,
        run_cmd=run_cmd,
        now_ms_fn=now_ms_fn,
    )
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
