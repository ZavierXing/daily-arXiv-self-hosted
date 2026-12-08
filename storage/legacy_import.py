"""Legacy JSONL importer storing un-suffixed historical snapshots at version=0."""

from __future__ import annotations

import json
import logging
import os
import re
import sqlite3
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

from storage.config import LEGACY_IMPORT_PROFILE, get_data_dir, get_db_path, get_store_dir
from storage.db import (
    conn as db_conn,
    copy_sqlite_snapshot_verified,
    write_tx,
)
from storage.jsonl import (
    StrictJsonlError,
    legacy_input_hash,
    validate_and_parse_historical_line,
)
from storage.locks import file_lock
from storage.migrate import initialize_database
from storage.schema import parse_managed_english_filename

logger = logging.getLogger(__name__)

_LEGACY_EN_CANDIDATE_RE = re.compile(r"\A\d{4}-\d{2}-\d{2}_AI_enhanced_English\.jsonl\Z")
MAX_REPORT_WARNINGS = 50


class LegacyImportError(RuntimeError):
    """Raised when legacy JSONL files contain malformed or invalid data."""


@dataclass
class LegacyImportReport:
    dry_run: bool
    files_scanned: int = 0
    lines_read: int = 0
    unique_ids: int = 0
    papers_inserted: int = 0
    versions_inserted: int = 0
    results_inserted: int = 0
    duplicates_skipped: int = 0
    hash_conflicts: int = 0
    date_conflicts: int = 0
    warnings_suppressed: int = 0
    warnings: list[str] = field(default_factory=list)


def _record_warning(report: LegacyImportReport, msg: str) -> None:
    logger.warning(msg)
    if len(report.warnings) < MAX_REPORT_WARNINGS:
        report.warnings.append(msg)
    else:
        report.warnings_suppressed += 1


def _discover_managed_files(data_dir: Path) -> list[tuple[str, Path]]:
    files: list[tuple[str, Path]] = []
    for entry in sorted(data_dir.iterdir(), key=lambda p: p.name):
        if not entry.is_file():
            continue
        if not _LEGACY_EN_CANDIDATE_RE.match(entry.name):
            continue
        file_date = parse_managed_english_filename(entry.name)
        if file_date is None:
            raise LegacyImportError(f"Invalid calendar date in managed filename: {entry}")
        files.append((file_date, entry))
    return files


def _stage_input_files(
    files: list[tuple[str, Path]],
    staging_conn: sqlite3.Connection,
    report: LegacyImportReport,
) -> None:
    """Single streaming pass over input files into disk-backed SQLite staging."""
    staging_conn.execute(
        """CREATE TABLE staged_rows (
            seq INTEGER PRIMARY KEY AUTOINCREMENT,
            file_path TEXT NOT NULL,
            line_no INTEGER NOT NULL,
            base_id TEXT NOT NULL,
            version INTEGER NOT NULL,
            file_date TEXT NOT NULL,
            ts_ms INTEGER NOT NULL,
            title TEXT NOT NULL,
            summary TEXT NOT NULL,
            authors_json TEXT NOT NULL,
            cats_json TEXT NOT NULL,
            primary_cat TEXT NOT NULL,
            content_hash TEXT NOT NULL,
            abs_url TEXT NOT NULL,
            pdf_url TEXT NOT NULL,
            decision TEXT NOT NULL,
            relevance REAL,
            relevance_is_int INTEGER NOT NULL,
            payload_json TEXT NOT NULL,
            warning TEXT
        )"""
    )
    staging_conn.execute("CREATE TABLE seen_ids (arxiv_id TEXT PRIMARY KEY)")

    staging_conn.execute("BEGIN")
    try:
        for file_date, file_path in files:
            try:
                with file_path.open("r", encoding="utf-8") as fh:
                    for line_no, raw_line in enumerate(fh, start=1):
                        line = raw_line.strip()
                        if not line:
                            continue
                        report.lines_read += 1
                        try:
                            rec, warning = validate_and_parse_historical_line(
                                line, file_path, line_no, file_date=file_date
                            )
                        except StrictJsonlError as exc:
                            raise LegacyImportError(str(exc)) from exc

                        staging_conn.execute(
                            "INSERT OR IGNORE INTO seen_ids (arxiv_id) VALUES (?)",
                            (rec["base_id"],),
                        )
                        rel = rec["relevance"]
                        rel_is_int = 1 if isinstance(rel, int) else 0
                        staging_conn.execute(
                            """INSERT INTO staged_rows (
                                file_path, line_no, base_id, version, file_date, ts_ms,
                                title, summary, authors_json, cats_json, primary_cat,
                                content_hash, abs_url, pdf_url, decision,
                                relevance, relevance_is_int, payload_json, warning
                            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                            (
                                str(file_path),
                                line_no,
                                rec["base_id"],
                                rec["version"],
                                rec["file_date"],
                                rec["ts_ms"],
                                rec["title"],
                                rec["summary"],
                                rec["authors_json"],
                                rec["cats_json"],
                                rec["primary_cat"],
                                rec["content_hash"],
                                rec["abs_url"],
                                rec["pdf_url"],
                                rec["decision"],
                                rel,
                                rel_is_int,
                                rec["payload_json"],
                                warning,
                            ),
                        )
            except UnicodeDecodeError as exc:
                raise LegacyImportError(
                    f"Invalid UTF-8 encoding in {file_path}: {exc}"
                ) from exc
        staging_conn.execute("COMMIT")
    except BaseException:
        if staging_conn.in_transaction:
            staging_conn.execute("ROLLBACK")
        raise

    report.unique_ids = int(
        staging_conn.execute("SELECT COUNT(*) FROM seen_ids").fetchone()[0]
    )


def _apply_staged_rows_to_connection(
    c: sqlite3.Connection,
    staging_conn: sqlite3.Connection,
    report: LegacyImportReport,
) -> None:
    """Consume disk-staged rows in stable order without re-reading public input files."""
    cur_stage = staging_conn.execute("SELECT * FROM staged_rows ORDER BY seq ASC")
    with write_tx(c):
        while True:
            batch = cur_stage.fetchmany(200)
            if not batch:
                break
            for row in batch:
                base_id = row["base_id"]
                version = int(row["version"])
                c_hash = row["content_hash"]
                ts_ms = int(row["ts_ms"])
                warning = row["warning"]
                if warning:
                    report.date_conflicts += 1
                    _record_warning(report, warning)

                # Check existing version snapshot BEFORE modifying papers or inserting results.
                existing_ver = c.execute(
                    "SELECT content_hash, content_source FROM paper_versions WHERE arxiv_id=? AND version=?",
                    (base_id, version),
                ).fetchone()
                if existing_ver is not None:
                    if existing_ver["content_hash"] != c_hash:
                        report.hash_conflicts += 1
                        msg = (
                            f"Content hash mismatch at {row['file_path']}:{row['line_no']} "
                            f"id={base_id} v{version} (source={existing_ver['content_source']}); "
                            "skipping incoming row"
                        )
                        _record_warning(report, msg)
                        continue
                    report.duplicates_skipped += 1
                else:
                    existing_paper = c.execute(
                        "SELECT latest_version FROM papers WHERE arxiv_id=?",
                        (base_id,),
                    ).fetchone()
                    if existing_paper is None:
                        c.execute(
                            """INSERT INTO papers (
                                arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                                first_seen_at, latest_version_first_seen_at, latest_version,
                                categories_json, primary_category, abs_url, pdf_url,
                                created_at, updated_at
                            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                            (
                                base_id,
                                row["file_date"],
                                ts_ms,
                                ts_ms,
                                ts_ms,
                                ts_ms,
                                version,
                                row["cats_json"],
                                row["primary_cat"],
                                row["abs_url"],
                                row["pdf_url"],
                                ts_ms,
                                ts_ms,
                            ),
                        )
                        report.papers_inserted += 1
                    else:
                        c.execute(
                            """UPDATE papers
                               SET latest_version = MAX(latest_version, ?),
                                   latest_version_first_seen_at = CASE
                                       WHEN ? > latest_version THEN ?
                                       ELSE latest_version_first_seen_at
                                   END
                               WHERE arxiv_id = ?""",
                            (version, version, ts_ms, base_id),
                        )

                    c.execute(
                        """INSERT INTO paper_versions (
                            arxiv_id, version, title, summary, authors_json,
                            content_hash, content_source, arxiv_published_at,
                            arxiv_updated_at, first_seen_at
                        ) VALUES (?,?,?,?,?,?,?,?,?,?)""",
                        (
                            base_id,
                            version,
                            row["title"],
                            row["summary"],
                            row["authors_json"],
                            c_hash,
                            "legacy_inferred",
                            ts_ms,
                            ts_ms,
                            ts_ms,
                        ),
                    )
                    report.versions_inserted += 1

                rel = row["relevance"]
                if rel is not None and row["relevance_is_int"]:
                    rel = int(rel)

                cur = c.execute(
                    """INSERT INTO analysis_results (
                        arxiv_id, version, analysis_profile, input_hash, prompt_version,
                        decision, relevance, payload_json, created_at, updated_at
                    ) VALUES (?,?,?,?,?,?,?,?,?,?)
                    ON CONFLICT(arxiv_id, version, analysis_profile) DO NOTHING""",
                    (
                        base_id,
                        version,
                        LEGACY_IMPORT_PROFILE,
                        legacy_input_hash(c_hash),
                        LEGACY_IMPORT_PROFILE,
                        row["decision"],
                        rel,
                        row["payload_json"],
                        ts_ms,
                        ts_ms,
                    ),
                )
                if cur.rowcount == 1:
                    report.results_inserted += 1


def import_legacy_jsonl(
    *,
    data_dir: str | os.PathLike[str] | None = None,
    db_path: str | os.PathLike[str] | None = None,
    store_dir: str | os.PathLike[str] | None = None,
    dry_run: bool = False,
) -> LegacyImportReport:
    """Import existing *_AI_enhanced_English.jsonl files as legacy_import_v1."""
    resolved_data_dir = get_data_dir(data_dir)
    resolved_store_dir = get_store_dir(store_dir)
    resolved_db_path = get_db_path(db_path=db_path, store_dir=resolved_store_dir)

    report = LegacyImportReport(dry_run=dry_run)
    db_exists = Path(resolved_db_path).exists()

    # Enforce identical DB initialization prerequisite across dry-run and real import:
    # an existing unmigrated DB must be explicitly migrated first.
    if db_exists and not dry_run:
        probe = db_conn(db_path=resolved_db_path, store_dir=resolved_store_dir)
        probe.close()

    if not resolved_data_dir.is_dir():
        if db_exists and dry_run:
            with tempfile.TemporaryDirectory(prefix="legacy-import-check-") as tmp_dir:
                tmp_store = Path(tmp_dir) / "store"
                snap_db = copy_sqlite_snapshot_verified(resolved_db_path, tmp_store)
                probe = db_conn(db_path=snap_db, store_dir=tmp_store)
                probe.close()
        return report

    files = _discover_managed_files(resolved_data_dir)
    report.files_scanned = len(files)

    with tempfile.TemporaryDirectory(prefix="legacy-import-") as tmp_dir:
        tmp_path = Path(tmp_dir)
        staging_db = tmp_path / "staging.sqlite3"
        staging_conn = sqlite3.connect(str(staging_db), isolation_level=None)
        staging_conn.row_factory = sqlite3.Row
        try:
            _stage_input_files(files, staging_conn, report)

            if dry_run:
                temp_target_dir = tmp_path / "store"
                temp_target_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
                if db_exists:
                    snap_db = copy_sqlite_snapshot_verified(resolved_db_path, temp_target_dir)
                    c = db_conn(db_path=snap_db, store_dir=temp_target_dir)
                else:
                    temp_target_db = temp_target_dir / "store.sqlite3"
                    initialize_database(db_path=temp_target_db, store_dir=temp_target_dir)
                    c = db_conn(db_path=temp_target_db, store_dir=temp_target_dir)
                try:
                    _apply_staged_rows_to_connection(c, staging_conn, report)
                finally:
                    c.close()
                return report

            if not db_exists:
                initialize_database(db_path=resolved_db_path, store_dir=resolved_store_dir)

            with file_lock("producer", store_dir=resolved_store_dir):
                with file_lock("publish", store_dir=resolved_store_dir):
                    c = db_conn(db_path=resolved_db_path, store_dir=resolved_store_dir)
                    try:
                        _apply_staged_rows_to_connection(c, staging_conn, report)
                    finally:
                        c.close()
        finally:
            staging_conn.close()

    return report


def main() -> int:
    import argparse

    ap = argparse.ArgumentParser(description="Import legacy English JSONL files into SQLite")
    ap.add_argument("--data-dir", default=None, help="Path to data directory")
    ap.add_argument("--db-path", default=None, help="Path to store.sqlite3")
    ap.add_argument("--store-dir", default=None, help="Path to ARXIV_STORE_DIR")
    ap.add_argument("--dry-run", action="store_true", help="Validate without modifying DB")
    args = ap.parse_args()

    rep = import_legacy_jsonl(
        data_dir=args.data_dir,
        db_path=args.db_path,
        store_dir=args.store_dir,
        dry_run=args.dry_run,
    )
    print(json.dumps(rep.__dict__, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
