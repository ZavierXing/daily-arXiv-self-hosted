"""Explicit latest-version profile backfill CLI under producer.lock only."""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Sequence

from storage.config import (
    ConfigError,
    get_analysis_profile,
    get_db_path,
    get_max_job_attempts,
    get_store_dir,
)
from storage.db import (
    DatabaseNotInitializedError,
    configure_connection,
    conn as db_conn,
    copy_sqlite_snapshot_verified,
    read_tx,
    write_tx,
)
from storage.locks import file_lock
from storage.schema import is_valid_date_str

DEFAULT_PROFILE_BACKFILL_BATCH_SIZE = 200
_REQUIRED_BACKFILL_TABLES = frozenset({"papers", "analysis_jobs", "analysis_results", "schema_meta"})


class BackfillError(RuntimeError):
    """Raised when profile backfill configuration, DB preflight, or arguments are invalid."""


class BackfillPartialFailureError(BackfillError):
    """Raised when backfill fails mid-run after earlier batches committed."""

    def __init__(self, message: str, *, report: BackfillReport, batch_index: int) -> None:
        super().__init__(message)
        self.report = report
        self.batch_index = batch_index


@dataclass
class BackfillReport:
    analysis_profile: str
    dry_run: bool
    batch_size: int
    from_date: str | None = None
    to_date: str | None = None
    scanned: int = 0
    inserted: int = 0
    reset: int = 0
    would_insert: int = 0
    would_reset: int = 0
    skipped: int = 0
    failed: int = 0
    batches: int = 0
    failed_batch: int | None = None
    error: str | None = None


def _resolve_batch_size(batch_size: int | None) -> int:
    if batch_size is not None:
        val = int(batch_size)
    else:
        raw = os.environ.get("PROFILE_BACKFILL_BATCH_SIZE", "").strip()
        if not raw:
            val = DEFAULT_PROFILE_BACKFILL_BATCH_SIZE
        else:
            try:
                val = int(raw)
            except ValueError as exc:
                raise BackfillError(
                    f"PROFILE_BACKFILL_BATCH_SIZE must be an integer, got {raw!r}"
                ) from exc
    if val <= 0:
        raise BackfillError(f"batch_size must be > 0, got {val}")
    return val


def _validate_date_bounds(from_date: str | None, to_date: str | None) -> None:
    if from_date is not None and not is_valid_date_str(from_date):
        raise BackfillError(f"Invalid --from-date {from_date!r}; expected YYYY-MM-DD")
    if to_date is not None and not is_valid_date_str(to_date):
        raise BackfillError(f"Invalid --to-date {to_date!r}; expected YYYY-MM-DD")
    if from_date is not None and to_date is not None and from_date > to_date:
        raise BackfillError(
            f"--from-date ({from_date}) must be <= --to-date ({to_date})"
        )


def _fetch_candidate_chunk(
    c: sqlite3.Connection,
    *,
    last_arxiv_id: str | None,
    from_date: str | None,
    to_date: str | None,
    limit: int,
    arxiv_ids: Sequence[str] | None = None,
) -> list[tuple[str, int]]:
    clauses = ["1=1"]
    params: list[Any] = []
    if last_arxiv_id is not None:
        clauses.append("p.arxiv_id > ?")
        params.append(last_arxiv_id)
    if from_date is not None:
        clauses.append("p.paper_date >= ?")
        params.append(from_date)
    if to_date is not None:
        clauses.append("p.paper_date <= ?")
        params.append(to_date)
    if arxiv_ids:
        placeholders = ",".join("?" for _ in arxiv_ids)
        clauses.append(f"p.arxiv_id IN ({placeholders})")
        params.extend(arxiv_ids)
    params.append(int(limit))
    sql = (
        f"SELECT p.arxiv_id, p.latest_version "
        f"FROM papers p "
        f"WHERE {' AND '.join(clauses)} "
        f"ORDER BY p.arxiv_id ASC LIMIT ?"
    )
    rows = c.execute(sql, tuple(params)).fetchall()
    return [(str(r["arxiv_id"]), int(r["latest_version"])) for r in rows]


def _classify_chunk(
    c: sqlite3.Connection,
    *,
    chunk: list[tuple[str, int]],
    profile: str,
) -> tuple[list[tuple[str, int]], list[tuple[str, int]], int]:
    """Classify chunk into (to_insert, to_reset, skipped_count)."""
    to_insert: list[tuple[str, int]] = []
    to_reset: list[tuple[str, int]] = []
    skipped = 0

    for arxiv_id, latest_ver in chunk:
        has_res = c.execute(
            """SELECT 1 FROM analysis_results
               WHERE arxiv_id = ? AND version = ? AND analysis_profile = ?""",
            (arxiv_id, latest_ver, profile),
        ).fetchone()
        if has_res is not None:
            skipped += 1
            continue

        job_row = c.execute(
            """SELECT status FROM analysis_jobs
               WHERE arxiv_id = ? AND version = ? AND analysis_profile = ?""",
            (arxiv_id, latest_ver, profile),
        ).fetchone()
        if job_row is None:
            to_insert.append((arxiv_id, latest_ver))
        elif str(job_row["status"]) in ("FAILED", "SUPERSEDED"):
            to_reset.append((arxiv_id, latest_ver))
        else:
            skipped += 1

    return to_insert, to_reset, skipped


def _open_verified_snapshot(resolved_db_path: Path, tmp_dir: str) -> sqlite3.Connection:
    """Copy DB+WAL+SHM to tmp_dir and open a read-only connection verified at target schema."""
    snap_path = copy_sqlite_snapshot_verified(resolved_db_path, tmp_dir)
    # Validate schema version via db_conn on the isolated temp copy, then inspect tables.
    c = db_conn(db_path=snap_path)
    try:
        tables = {
            str(r[0])
            for r in c.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        missing = sorted(_REQUIRED_BACKFILL_TABLES - tables)
        if missing:
            raise BackfillError(
                f"Database at {resolved_db_path} is missing required tables {missing}; "
                "initialize/migrate database first"
            )
    except Exception:
        c.close()
        raise
    c.close()
    ro = sqlite3.connect(
        snap_path.as_uri() + "?mode=ro",
        uri=True,
        timeout=15.0,
        isolation_level=None,
    )
    configure_connection(ro, busy_timeout_ms=15000, foreign_keys=True)
    return ro


def _preflight_initialized_store(resolved_store_dir: Path, resolved_db_path: Path) -> None:
    """Verify store/DB exist and match current initialized schema without modifying store_dir."""
    if not resolved_store_dir.is_dir() or not resolved_db_path.is_file():
        raise BackfillError(
            f"Database does not exist at {resolved_db_path}; initialize database first"
        )
    try:
        with tempfile.TemporaryDirectory(prefix="backfill-preflight-") as td:
            c = _open_verified_snapshot(resolved_db_path, td)
            c.close()
    except BackfillError:
        raise
    except (DatabaseNotInitializedError, sqlite3.Error, FileNotFoundError, ValueError) as exc:
        raise BackfillError(
            f"Database at {resolved_db_path} is not initialized at current schema: {exc}"
        ) from exc


def enqueue_profile_backfill(
    *,
    db_path: str | os.PathLike[str] | None = None,
    store_dir: str | os.PathLike[str] | None = None,
    focus_path: str | os.PathLike[str] | None = None,
    from_date: str | None = None,
    to_date: str | None = None,
    batch_size: int | None = None,
    dry_run: bool = False,
    arxiv_ids: Sequence[str] | None = None,
) -> BackfillReport:
    """Enqueue or reset latest-version analysis jobs for the validated current profile."""
    _validate_date_bounds(from_date, to_date)
    targeted_ids = sorted(
        {str(arxiv_id).strip() for arxiv_id in (arxiv_ids or ()) if str(arxiv_id).strip()}
    )
    eff_batch_size = _resolve_batch_size(batch_size)
    try:
        current_profile = get_analysis_profile(focus_path)
        eff_max_attempts = get_max_job_attempts()
    except ConfigError as exc:
        raise BackfillError(str(exc)) from exc

    resolved_store_dir = get_store_dir(store_dir)
    resolved_db_path = get_db_path(db_path=db_path, store_dir=resolved_store_dir)
    _preflight_initialized_store(resolved_store_dir, resolved_db_path)

    report = BackfillReport(
        analysis_profile=current_profile,
        dry_run=bool(dry_run),
        batch_size=eff_batch_size,
        from_date=from_date,
        to_date=to_date,
    )

    # Maintenance lock discipline: acquire ONLY producer.lock, never publish.lock.
    with file_lock("producer", store_dir=resolved_store_dir):
        if dry_run:
            with tempfile.TemporaryDirectory(prefix="backfill-dryrun-") as td:
                c = _open_verified_snapshot(resolved_db_path, td)
                try:
                    last_id: str | None = None
                    while True:
                        with read_tx(c):
                            chunk = _fetch_candidate_chunk(
                                c,
                                last_arxiv_id=last_id,
                                from_date=from_date,
                                to_date=to_date,
                                limit=eff_batch_size,
                                arxiv_ids=targeted_ids or None,
                            )
                            if not chunk:
                                break
                            to_insert, to_reset, skipped = _classify_chunk(
                                c, chunk=chunk, profile=current_profile
                            )
                        report.batches += 1
                        report.scanned += len(chunk)
                        report.would_insert += len(to_insert)
                        report.would_reset += len(to_reset)
                        report.skipped += skipped
                        last_id = chunk[-1][0]
                finally:
                    c.close()
        else:
            c = db_conn(db_path=resolved_db_path, store_dir=resolved_store_dir)
            try:
                last_id = None
                batch_num = 0
                while True:
                    batch_num += 1
                    chunk: list[tuple[str, int]] = []
                    now_ms = int(time.time() * 1000)
                    try:
                        with write_tx(c):
                            chunk = _fetch_candidate_chunk(
                                c,
                                last_arxiv_id=last_id,
                                from_date=from_date,
                                to_date=to_date,
                                limit=eff_batch_size,
                                arxiv_ids=targeted_ids or None,
                            )
                            if not chunk:
                                break
                            to_insert, to_reset, skipped = _classify_chunk(
                                c, chunk=chunk, profile=current_profile
                            )
                            insert_set = {aid for aid, _ in to_insert}
                            reset_set = {aid for aid, _ in to_reset}
                            target_ids = [aid for aid, _ in chunk if aid in insert_set or aid in reset_set]
                            batch_inserted = 0
                            batch_reset = 0
                            if target_ids:
                                placeholders = ",".join("?" for _ in target_ids)
                                returned = c.execute(
                                    f"""INSERT INTO analysis_jobs (
                                            arxiv_id, version, analysis_profile, status, attempt_count, max_attempts, created_at
                                        )
                                        SELECT
                                            p.arxiv_id,
                                            p.latest_version,
                                            ?,
                                            'PENDING',
                                            0,
                                            ?,
                                            ?
                                        FROM papers p
                                        WHERE p.arxiv_id IN ({placeholders})
                                          AND NOT EXISTS (
                                              SELECT 1 FROM analysis_results r
                                              WHERE r.arxiv_id = p.arxiv_id
                                                AND r.version = p.latest_version
                                                AND r.analysis_profile = ?
                                          )
                                        ON CONFLICT (arxiv_id, version, analysis_profile) DO UPDATE SET
                                            status = 'PENDING',
                                            attempt_count = 0,
                                            next_retry_at = NULL,
                                            lease_until = NULL,
                                            lease_token = lease_token + 1,
                                            worker_id = NULL,
                                            last_error = NULL,
                                            error_class = NULL,
                                            completed_at = NULL
                                        WHERE analysis_jobs.status IN ('FAILED', 'SUPERSEDED')
                                          AND NOT EXISTS (
                                              SELECT 1 FROM analysis_results r
                                              WHERE r.arxiv_id = analysis_jobs.arxiv_id
                                                AND r.version = analysis_jobs.version
                                                AND r.analysis_profile = analysis_jobs.analysis_profile
                                          )
                                        RETURNING arxiv_id""",
                                    (current_profile, eff_max_attempts, now_ms, *target_ids, current_profile),
                                ).fetchall()
                                for row in returned:
                                    aid = str(row["arxiv_id"])
                                    if aid in insert_set:
                                        batch_inserted += 1
                                    elif aid in reset_set:
                                        batch_reset += 1
                        report.inserted += batch_inserted
                        report.reset += batch_reset
                        report.batches += 1
                        report.scanned += len(chunk)
                        report.skipped += skipped
                        last_id = chunk[-1][0]
                    except Exception as exc:
                        report.failed += len(chunk) if chunk else 1
                        report.failed_batch = batch_num
                        report.error = str(exc)
                        raise BackfillPartialFailureError(
                            f"Backfill failed at batch {batch_num} after {report.batches} committed batches "
                            f"(inserted={report.inserted}, reset={report.reset}, skipped={report.skipped}): {exc}",
                            report=report,
                            batch_index=batch_num,
                        ) from exc
            finally:
                c.close()

    return report


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description="Enqueue latest-version jobs for the current ANALYSIS_PROFILE"
    )
    ap.add_argument(
        "--current-profile",
        action="store_true",
        required=True,
        help="Compute and validate ANALYSIS_PROFILE from environment and research focus",
    )
    ap.add_argument(
        "--dry-run",
        action="store_true",
        help="Compute counts without modifying the database",
    )
    ap.add_argument("--from-date", default=None, help="Inclusive start paper_date (YYYY-MM-DD)")
    ap.add_argument("--to-date", default=None, help="Inclusive end paper_date (YYYY-MM-DD)")
    ap.add_argument(
        "--arxiv-ids",
        default=None,
        help="Comma-separated arXiv IDs to target (default: all candidates)",
    )
    ap.add_argument("--batch-size", type=int, default=None, help="Rows per transaction (default 200)")
    ap.add_argument("--db-path", default=None, help="Path to store.sqlite3")
    ap.add_argument("--store-dir", default=None, help="Path to ARXIV_STORE_DIR")
    ap.add_argument("--focus-path", default=None, help="Path to research_focus.txt")
    args = ap.parse_args(argv)

    target_ids = None
    if args.arxiv_ids:
        target_ids = [part.strip() for part in args.arxiv_ids.split(",") if part.strip()]

    try:
        rep = enqueue_profile_backfill(
            db_path=args.db_path,
            store_dir=args.store_dir,
            focus_path=args.focus_path,
            from_date=args.from_date,
            to_date=args.to_date,
            batch_size=args.batch_size,
            dry_run=args.dry_run,
            arxiv_ids=target_ids,
        )
    except BackfillPartialFailureError as exc:
        print(json.dumps(exc.report.__dict__, ensure_ascii=False, indent=2))
        print(f"BACKFILL ERROR: {exc}", file=sys.stderr)
        return 2
    except (BackfillError, ConfigError) as exc:
        print(f"BACKFILL ERROR: {exc}", file=sys.stderr)
        return 2

    print(json.dumps(rep.__dict__, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
