"""Retention engine: zero-write WAL dry-run, single-transaction cleanup, response GC, and rebuild handoff."""

from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import sqlite3
import stat
import subprocess
import tempfile
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable
from urllib.parse import quote

from consumer.queue import (
    _unlink_confined_account_intake_entries,
    _unlink_confined_proof_entries,
    recover_expired_leases_in_tx,
    recover_pending_account_outcomes_in_tx,
    supersede_obsolete_versions_in_tx,
    supersede_stale_profiles_in_tx,
)
from consumer.scheduler import reconcile_consumer_schedule
from producer.producer import DEFAULT_STAGING_TTL_HOURS, _parse_pos_int
from publisher.publisher import rebuild_all_from_db
from storage.config import (
    capture_profile_snapshot,
    get_assets_dir,
    get_data_dir,
    get_db_path,
    get_store_dir,
)
from storage.db import conn as db_conn, read_tx, write_tx
from storage.locks import (
    LockAcquisitionError,
    file_lock,
    list_confined_files,
    resolve_confined_store_subpath,
)
from storage.migrate import initialize_database
from storage.schema import parse_json_strict, parse_managed_english_filename

logger = logging.getLogger(__name__)

DEFAULT_RETENTION_DAYS = 60
_LLM_RESPONSES_DIR = "llm_responses"
# Cover short concurrent WAL commits with a bounded retry window; a writer that
# never pauses still fails closed instead of reading a torn snapshot.
_DRY_RUN_COPY_MAX_ATTEMPTS = 20
_DRY_RUN_COPY_RETRY_BASE_S = 0.01
_DRY_RUN_COPY_RETRY_MAX_S = 0.1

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


def _stat_sig(path: Path) -> tuple[int, int, int] | None:
    try:
        st = path.stat()
        return (int(st.st_ino), int(st.st_size), int(st.st_mtime_ns))
    except FileNotFoundError:
        return None


def _snapshot_sqlite_to_tempdir(
    db_path: Path, tmp_dir: Path
) -> Path:
    """Copy store.sqlite3 (+ -wal/-shm if present) consistently without modifying source dir."""
    wal_path = Path(f"{db_path}-wal")
    shm_path = Path(f"{db_path}-shm")
    dst_db = tmp_dir / db_path.name
    dst_wal = tmp_dir / wal_path.name
    dst_shm = tmp_dir / shm_path.name

    for attempt in range(_DRY_RUN_COPY_MAX_ATTEMPTS):
        pre_db = _stat_sig(db_path)
        pre_wal = _stat_sig(wal_path)
        if pre_db is None:
            raise FileNotFoundError(f"Database file not found: {db_path}")

        for dst in (dst_db, dst_wal, dst_shm):
            if dst.exists():
                dst.unlink()

        shutil.copyfile(db_path, dst_db)
        if pre_wal is not None and wal_path.is_file():
            shutil.copyfile(wal_path, dst_wal)
        if shm_path.is_file():
            try:
                shutil.copyfile(shm_path, dst_shm)
            except FileNotFoundError:
                pass

        post_db = _stat_sig(db_path)
        post_wal = _stat_sig(wal_path)
        if pre_db == post_db and pre_wal == post_wal:
            return dst_db
        if attempt + 1 < _DRY_RUN_COPY_MAX_ATTEMPTS:
            time.sleep(
                min(
                    _DRY_RUN_COPY_RETRY_BASE_S * (attempt + 1),
                    _DRY_RUN_COPY_RETRY_MAX_S,
                )
            )

    raise RuntimeError(
        f"Could not capture a consistent snapshot of {db_path} and its WAL after {_DRY_RUN_COPY_MAX_ATTEMPTS} attempts"
    )


def _run_dry_run(
    *,
    db_path: Path,
    cutoff_date: str,
    now_ms: int,
    staging_ttl_hours: int,
) -> tuple[int, dict[str, Any]]:
    """Evaluate retention candidates on an isolated read-only temp copy without touching store_dir."""
    staging_cutoff_ms = int(now_ms) - int(staging_ttl_hours) * 3600 * 1000
    with tempfile.TemporaryDirectory(prefix="arxiv-retention-dry-") as td:
        tmp_db = _snapshot_sqlite_to_tempdir(db_path, Path(td))
        ro_uri = f"file:{quote(str(tmp_db.resolve()), safe='/')}?mode=ro"
        ro_conn = sqlite3.connect(ro_uri, uri=True, timeout=5.0)
        ro_conn.row_factory = sqlite3.Row
        try:
            rows = ro_conn.execute(
                f"{_CANDIDATES_CTE_SQL} ORDER BY e.paper_date ASC, e.arxiv_id ASC",
                {
                    "cutoff_date": cutoff_date,
                    "staging_cutoff_ms": staging_cutoff_ms,
                    "now_ms": int(now_ms),
                },
            ).fetchall()
            candidate_ids = [str(r["arxiv_id"]) for r in rows]
        finally:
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
    for row in rows:
        rel_path = str(row["response_path"] or "")
        try:
            target = resolve_confined_store_subpath(store_dir, _LLM_RESPONSES_DIR, rel_path)
        except (ValueError, NotADirectoryError) as exc:
            logger.warning("Dropping unsafe response_gc_queue path %r: %s", rel_path, exc)
            with write_tx(c):
                c.execute(
                    "DELETE FROM response_gc_queue WHERE response_path = ?",
                    (rel_path,),
                )
            continue

        try:
            st = os.lstat(target)
        except FileNotFoundError:
            with write_tx(c):
                c.execute(
                    "DELETE FROM response_gc_queue WHERE response_path = ?",
                    (rel_path,),
                )
            continue

        if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
            logger.warning(
                "Refusing non-regular or symlink response_gc_queue target %r; dropping row",
                rel_path,
            )
            with write_tx(c):
                c.execute(
                    "DELETE FROM response_gc_queue WHERE response_path = ?",
                    (rel_path,),
                )
            continue

        try:
            os.unlink(target)
            removed += 1
        except FileNotFoundError:
            pass
        except OSError as exc:
            logger.warning("Failed to unlink queued response %r: %s", rel_path, exc)
            continue

        with write_tx(c):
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
        rel_files = list_confined_files(store_dir, _LLM_RESPONSES_DIR, recursive=True)
    except Exception as exc:
        logger.warning("Failed listing %s for orphan cleanup: %s", _LLM_RESPONSES_DIR, exc)
        return 0
    if not rel_files:
        return 0

    with read_tx(c):
        referenced = {
            str(r["response_path"])
            for r in c.execute(
                "SELECT DISTINCT response_path FROM llm_attempts WHERE response_path IS NOT NULL"
            ).fetchall()
        }
        queued = {
            str(r["response_path"])
            for r in c.execute("SELECT response_path FROM response_gc_queue").fetchall()
        }

    cutoff_ns = (int(now_ms) - int(retention_days) * 86400 * 1000) * 1_000_000
    removed = 0
    for rel_path in rel_files:
        if rel_path in referenced or rel_path in queued:
            continue
        try:
            target = resolve_confined_store_subpath(store_dir, _LLM_RESPONSES_DIR, rel_path)
            st = os.lstat(target)
        except (FileNotFoundError, ValueError, NotADirectoryError):
            continue
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
            continue
        if int(st.st_mtime_ns) >= cutoff_ns:
            continue
        try:
            os.unlink(target)
            removed += 1
        except OSError as exc:
            logger.warning("Failed removing orphan response %r: %s", rel_path, exc)
    return removed


def _validate_managed_english_jsonl_files(data_dir: Path) -> None:
    """Validate every managed English JSONL file line by line before deleting any DB rows."""
    if not data_dir.is_dir():
        return
    entries = sorted(data_dir.iterdir(), key=lambda p: p.name)
    for entry in entries:
        if not entry.is_file() or parse_managed_english_filename(entry.name) is None:
            continue
        with entry.open("r", encoding="utf-8") as fh:
            for lineno, raw_line in enumerate(fh, start=1):
                line = raw_line.strip()
                if not line:
                    continue
                obj = parse_json_strict(line)
                if not isinstance(obj, dict) or not str(obj.get("id") or "").strip():
                    raise ValueError(
                        f"Malformed record in {entry.name}:{lineno}: expected JSON object with non-empty 'id'"
                    )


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


def _schedule_retention_resume(run_cmd: Callable[..., Any]) -> None:
    cmd = [
        "systemd-run",
        "--user",
        "--on-active=600s",
        "--unit=arxiv-retention-resume",
        "--timer-property=AccuracySec=1s",
        "systemctl",
        "--user",
        "start",
        "arxiv-retention.service",
    ]
    try:
        proc = run_cmd(cmd, capture_output=True, text=True, check=False)
        if getattr(proc, "returncode", 0) != 0:
            logger.warning(
                "Failed scheduling arxiv-retention-resume.timer: %s",
                (getattr(proc, "stderr", "") or getattr(proc, "stdout", "") or "").strip(),
            )
    except Exception as exc:
        logger.warning("Exception scheduling arxiv-retention-resume.timer: %s", exc)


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
    run_cmd: Callable[..., Any] = subprocess.run,
    now_ms_fn: Callable[[], int] = _default_now_ms,
) -> tuple[int, dict[str, Any]]:
    """Run retention dry-run or live cleanup, returning (exit_code, report_dict)."""
    resolved_store_dir = get_store_dir(store_dir)
    resolved_db_path = get_db_path(db_path=db_path, store_dir=resolved_store_dir)
    resolved_data_dir = get_data_dir(data_dir)
    resolved_assets_dir = get_assets_dir(assets_dir)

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

    if eff_dry_run:
        try:
            return _run_dry_run(
                db_path=resolved_db_path,
                cutoff_date=cutoff_date,
                now_ms=now_ms,
                staging_ttl_hours=eff_staging_ttl,
            )
        except Exception as exc:
            logger.error("Retention dry-run failed: %s", exc)
            return 1, {"dry_run": True, "cutoff_date": cutoff_date, "error": str(exc)}

    eff_profile = (
        current_profile
        if current_profile is not None
        else capture_profile_snapshot().analysis_profile
    )
    initialize_database(db_path=resolved_db_path, store_dir=resolved_store_dir)
    c = db_conn(db_path=resolved_db_path, store_dir=resolved_store_dir)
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
                with file_lock("publish", store_dir=resolved_store_dir, blocking=False):
                    gc_removed += drain_response_gc_queue(c, resolved_store_dir)

                    try:
                        _validate_managed_english_jsonl_files(resolved_data_dir)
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

                    staging_cutoff_ms = int(now_ms) - int(eff_staging_ttl) * 3600 * 1000
                    needs_rebuild = False
                    with write_tx(c):
                        recover_pending_account_outcomes_in_tx(
                            c,
                            now_ms=now_ms,
                            expired_only=True,
                            store_dir=resolved_store_dir,
                            replayed_files_out=replayed_intake,
                        )
                        supersede_stale_profiles_in_tx(c, current_profile=eff_profile)
                        supersede_obsolete_versions_in_tx(c)
                        _, proof_to_unlink = recover_expired_leases_in_tx(
                            c,
                            current_profile=eff_profile,
                            now_ms=now_ms,
                            store_dir=resolved_store_dir,
                        )
                        c.execute(
                            "DELETE FROM review_inflight WHERE expires_at < ?",
                            (now_ms,),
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

                        c.execute(
                            """INSERT OR IGNORE INTO response_gc_queue (response_path, enqueued_at)
                               SELECT DISTINCT la.response_path, :now_ms
                               FROM llm_attempts la
                               WHERE la.response_path IS NOT NULL
                                 AND TRIM(la.response_path) <> ''
                                 AND la.arxiv_id IN (SELECT arxiv_id FROM temp.expired_candidates)
                                 AND NOT EXISTS (
                                     SELECT 1 FROM llm_attempts la2
                                     WHERE la2.response_path = la.response_path
                                       AND la2.arxiv_id NOT IN (SELECT arxiv_id FROM temp.expired_candidates)
                                 )""",
                            {"now_ms": now_ms},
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
                                   ON CONFLICT(paper_date) DO UPDATE SET updated_at = excluded.updated_at""",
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
                        for tbl, col in (
                            ("paper_versions", "arxiv_id"),
                            ("analysis_results", "arxiv_id"),
                            ("analysis_jobs", "arxiv_id"),
                            ("llm_attempts", "arxiv_id"),
                            ("staging_papers", "arxiv_id"),
                            ("review_inflight", "arxiv_id"),
                            ("reviews", "id"),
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
                            finished_at=int(now_ms_fn()),
                            cutoff_date=cutoff_date,
                            deleted_papers=deleted_papers,
                            rebuilt_files=0,
                            status="ok",
                            error=None,
                        )
                        c.execute("DROP TABLE temp.expired_candidates")

                    if replayed_intake:
                        _unlink_confined_account_intake_entries(resolved_store_dir, replayed_intake)
                    if proof_to_unlink:
                        _unlink_confined_proof_entries(proof_to_unlink)

                    if needs_rebuild:
                        rep = rebuild_all_from_db(
                            c,
                            db_path=resolved_db_path,
                            store_dir=resolved_store_dir,
                            data_dir=resolved_data_dir,
                            assets_dir=resolved_assets_dir,
                            assume_locked=True,
                            current_profile=eff_profile,
                        )
                        rebuilt_files = len(rep.dates_written)
                        with write_tx(c):
                            c.execute(
                                "UPDATE retention_runs SET rebuilt_files = ?, finished_at = ? WHERE run_id = ?",
                                (rebuilt_files, int(now_ms_fn()), run_id),
                            )

                    gc_removed += drain_response_gc_queue(c, resolved_store_dir)
                    orphans_removed = _purge_orphan_responses(
                        c,
                        resolved_store_dir,
                        now_ms=now_ms,
                        retention_days=eff_retention_days,
                    )
        except LockAcquisitionError as exc:
            logger.info("Retention skipped because business lock is busy: %s", exc)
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
            _schedule_retention_resume(run_cmd)
            return 0, {
                "dry_run": False,
                "run_id": run_id,
                "cutoff_date": cutoff_date,
                "status": "skipped",
            }
    finally:
        c.close()

    try:
        reconcile_consumer_schedule(
            db_path=resolved_db_path,
            store_dir=resolved_store_dir,
            now_ms_fn=now_ms_fn,
            run_cmd=run_cmd,
        )
    except LockAcquisitionError as exc:
        logger.warning("Deferring consumer schedule reconcile after retention: %s", exc)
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
