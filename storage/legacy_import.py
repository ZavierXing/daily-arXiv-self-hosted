"""Legacy JSONL importer storing un-suffixed historical snapshots at version=0."""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import re
import shutil
import sqlite3
import tempfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

from storage.config import LEGACY_IMPORT_PROFILE, get_data_dir, get_db_path, get_store_dir
from storage.db import conn as db_conn, write_tx
from storage.locks import file_lock
from storage.migrate import initialize_database
from storage.schema import (
    compute_content_hash,
    is_valid_arxiv_id,
    parse_arxiv_id_version,
    parse_managed_english_filename,
)

logger = logging.getLogger(__name__)

_LEGACY_EN_CANDIDATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}_AI_enhanced_English\.jsonl$")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_CORE_AI_KEYS = ("tldr", "motivation", "method", "result", "conclusion")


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
    warnings: list[str] = field(default_factory=list)


def _date_to_utc_ms(date_str: str) -> int:
    dt = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def _coerce_authors(raw_authors) -> list[str]:
    if raw_authors is None:
        return []
    if isinstance(raw_authors, list):
        return [str(a) for a in raw_authors]
    if isinstance(raw_authors, str):
        return [a.strip() for a in raw_authors.split(",") if a.strip()]
    return [str(raw_authors)]


def _coerce_categories(raw_cats, raw_primary) -> tuple[list[str], str]:
    if isinstance(raw_cats, list):
        cats = [str(c).strip() for c in raw_cats if str(c).strip()]
    elif isinstance(raw_cats, str) and raw_cats.strip():
        cats = [raw_cats.strip()]
    elif raw_cats is None:
        cats = []
    else:
        raise ValueError("categories must be a list or string")

    primary = str(raw_primary or "").strip()
    if not primary and cats:
        primary = cats[0]
    if primary:
        cats = [primary] + [c for c in cats if c != primary]
    return cats, primary


def _coerce_numeric_relevance(raw_rel) -> int | float | None:
    if raw_rel is None:
        return None
    if isinstance(raw_rel, bool):
        raise ValueError("relevance_score must not be boolean")
    if isinstance(raw_rel, int):
        return raw_rel
    if isinstance(raw_rel, float):
        if math.isnan(raw_rel) or math.isinf(raw_rel):
            raise ValueError(f"relevance_score must be finite, got {raw_rel!r}")
        return raw_rel
    if isinstance(raw_rel, str):
        text = raw_rel.strip()
        if not text:
            return None
        try:
            return int(text)
        except ValueError:
            try:
                val = float(text)
            except ValueError as exc:
                raise ValueError(f"Invalid relevance_score {raw_rel!r}") from exc
            if math.isnan(val) or math.isinf(val):
                raise ValueError(f"relevance_score must be finite, got {raw_rel!r}")
            return val
    raise ValueError(f"Invalid relevance_score type: {type(raw_rel).__name__}")


def _build_legacy_payload(row: dict) -> tuple[int | float | None, str]:
    relevance = _coerce_numeric_relevance(row.get("relevance_score"))

    raw_ai = row.get("AI")
    if raw_ai is None:
        ai_preserved: dict = {}
    elif isinstance(raw_ai, dict):
        ai_preserved = dict(raw_ai)
    else:
        raise ValueError("AI field must be an object")

    for k in _CORE_AI_KEYS:
        if k not in ai_preserved or ai_preserved[k] is None:
            ai_preserved[k] = ""
        else:
            ai_preserved[k] = str(ai_preserved[k])

    raw_deep = row.get("deep", False)
    if not isinstance(raw_deep, bool):
        raise ValueError("deep must be a boolean")

    raw_tags = row.get("trend_tags")
    if raw_tags is None:
        trend_tags: list[str] = []
    elif isinstance(raw_tags, list):
        trend_tags = [str(t) for t in raw_tags]
    else:
        raise ValueError("trend_tags must be a list")

    payload = {
        "AI": ai_preserved,
        "topic": "" if row.get("topic") is None else str(row.get("topic")),
        "relevance_reason": (
            "" if row.get("relevance_reason") is None else str(row.get("relevance_reason"))
        ),
        "deep": raw_deep,
        "trend_tags": trend_tags,
    }
    return relevance, json.dumps(payload, ensure_ascii=False)


def _legacy_input_hash(content_hash: str) -> str:
    return hashlib.sha256(f"{content_hash}|{LEGACY_IMPORT_PROFILE}".encode("utf-8")).hexdigest()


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


def _validate_and_normalize_line(
    file_date: str, file_path: Path, line_no: int, raw_line: str
) -> tuple[dict, str | None]:
    """Validate and normalize a single JSONL line into canonical DB fields."""
    try:
        item = json.loads(raw_line)
    except json.JSONDecodeError as exc:
        raise LegacyImportError(f"Malformed JSONL at {file_path}:{line_no}: {exc}") from exc

    if not isinstance(item, dict) or not item.get("id"):
        raise LegacyImportError(f"Missing 'id' object at {file_path}:{line_no}")

    raw_id = str(item["id"]).strip()
    if not is_valid_arxiv_id(raw_id):
        raise LegacyImportError(f"Invalid arXiv id {raw_id!r} at {file_path}:{line_no}")

    base_id, parsed_ver, has_explicit = parse_arxiv_id_version(raw_id)
    version = parsed_ver if has_explicit else 0

    warning: str | None = None
    row_date = str(item.get("date") or "").strip()
    if row_date and _DATE_RE.match(row_date) and row_date != file_date:
        warning = (
            f"Date mismatch at {file_path}:{line_no} id={base_id}: "
            f"row_date={row_date} != file_date={file_date}; using file_date"
        )

    try:
        cats, primary_cat = _coerce_categories(
            item.get("categories"), item.get("primary_category")
        )
        if not cats or not primary_cat:
            raise ValueError("categories/primary_category must be non-empty")
        authors = _coerce_authors(item.get("authors"))
        relevance, payload_json = _build_legacy_payload(item)
    except ValueError as exc:
        raise LegacyImportError(
            f"Invalid publishable row at {file_path}:{line_no} id={base_id}: {exc}"
        ) from exc

    ts_ms = _date_to_utc_ms(file_date)
    title = str(item.get("title") or "")
    summary = str(item.get("summary") or "")
    c_hash = compute_content_hash(title, summary, authors)
    abs_url = str(item.get("abs") or f"https://arxiv.org/abs/{base_id}")
    pdf_url = str(item.get("pdf") or f"https://arxiv.org/pdf/{base_id}")
    decision = item.get("decision")
    if decision not in ("INCLUDE", "EXCLUDE", "UNCERTAIN"):
        decision = "INCLUDE"

    normalized = {
        "base_id": base_id,
        "version": version,
        "file_date": file_date,
        "ts_ms": ts_ms,
        "title": title,
        "summary": summary,
        "authors_json": json.dumps(authors, ensure_ascii=False),
        "cats_json": json.dumps(cats, ensure_ascii=False),
        "primary_cat": primary_cat,
        "content_hash": c_hash,
        "abs_url": abs_url,
        "pdf_url": pdf_url,
        "decision": decision,
        "relevance": relevance,
        "payload_json": payload_json,
    }
    return normalized, warning


def _stream_files(files: list[tuple[str, Path]]) -> Iterator[tuple[Path, int, dict, str | None]]:
    for file_date, file_path in files:
        with file_path.open("r", encoding="utf-8") as fh:
            for line_no, raw_line in enumerate(fh, start=1):
                line = raw_line.strip()
                if not line:
                    continue
                normalized, warning = _validate_and_normalize_line(
                    file_date, file_path, line_no, line
                )
                yield file_path, line_no, normalized, warning


def _apply_rows_to_connection(
    c: sqlite3.Connection,
    files: list[tuple[str, Path]],
    staging_conn: sqlite3.Connection,
    report: LegacyImportReport,
) -> None:
    """Stream validated rows into target SQLite connection without buffering rows in Python RAM."""
    with write_tx(c):
        for file_path, line_no, rec, warning in _stream_files(files):
            base_id = rec["base_id"]
            version = rec["version"]
            c_hash = rec["content_hash"]
            ts_ms = rec["ts_ms"]

            if warning:
                report.date_conflicts += 1
                report.warnings.append(warning)
                logger.warning(warning)

            staging_conn.execute(
                "INSERT OR IGNORE INTO seen_ids (arxiv_id) VALUES (?)", (base_id,)
            )

            # Check existing version snapshot BEFORE modifying papers or inserting results.
            existing_ver = c.execute(
                "SELECT content_hash, content_source FROM paper_versions WHERE arxiv_id=? AND version=?",
                (base_id, version),
            ).fetchone()
            if existing_ver is not None:
                if existing_ver["content_hash"] != c_hash:
                    report.hash_conflicts += 1
                    msg = (
                        f"Content hash mismatch at {file_path}:{line_no} "
                        f"id={base_id} v{version} (source={existing_ver['content_source']}); "
                        "skipping incoming row"
                    )
                    report.warnings.append(msg)
                    logger.warning(msg)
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
                            rec["file_date"],
                            ts_ms,
                            ts_ms,
                            ts_ms,
                            ts_ms,
                            version,
                            rec["cats_json"],
                            rec["primary_cat"],
                            rec["abs_url"],
                            rec["pdf_url"],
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
                        rec["title"],
                        rec["summary"],
                        rec["authors_json"],
                        c_hash,
                        "legacy_inferred",
                        ts_ms,
                        ts_ms,
                        ts_ms,
                    ),
                )
                report.versions_inserted += 1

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
                    _legacy_input_hash(c_hash),
                    LEGACY_IMPORT_PROFILE,
                    rec["decision"],
                    rec["relevance"],
                    rec["payload_json"],
                    ts_ms,
                    ts_ms,
                ),
            )
            if cur.rowcount == 1:
                report.results_inserted += 1

    report.unique_ids = int(
        staging_conn.execute("SELECT COUNT(*) FROM seen_ids").fetchone()[0]
    )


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
    if not resolved_data_dir.is_dir():
        return report

    files = _discover_managed_files(resolved_data_dir)
    report.files_scanned = len(files)

    # Pass 1: stream and validate every line before touching live store or temp DB.
    line_count = 0
    for _file_path, _line_no, _rec, _warning in _stream_files(files):
        line_count += 1
    report.lines_read = line_count

    with tempfile.TemporaryDirectory(prefix="legacy-import-") as tmp_dir:
        tmp_path = Path(tmp_dir)
        staging_db = tmp_path / "staging.sqlite3"
        staging_conn = sqlite3.connect(str(staging_db))
        try:
            staging_conn.execute("CREATE TABLE seen_ids (arxiv_id TEXT PRIMARY KEY)")

            if dry_run:
                temp_target_dir = tmp_path / "store"
                temp_target_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
                temp_target_db = temp_target_dir / "store.sqlite3"
                if Path(resolved_db_path).is_file():
                    shutil.copy2(resolved_db_path, temp_target_db)
                    for suffix in ("-wal", "-shm"):
                        sidecar = Path(f"{resolved_db_path}{suffix}")
                        if sidecar.is_file():
                            shutil.copy2(sidecar, Path(f"{temp_target_db}{suffix}"))
                initialize_database(db_path=temp_target_db, store_dir=temp_target_dir)
                c = db_conn(db_path=temp_target_db)
                try:
                    _apply_rows_to_connection(c, files, staging_conn, report)
                finally:
                    c.close()
                return report

            if not Path(resolved_db_path).is_file():
                initialize_database(db_path=resolved_db_path, store_dir=resolved_store_dir)

            lock_dir = (
                resolved_db_path.parent
                if db_path is not None and store_dir is None
                else resolved_store_dir
            )
            with file_lock("producer", store_dir=lock_dir):
                with file_lock("publish", store_dir=lock_dir):
                    c = db_conn(db_path=resolved_db_path)
                    try:
                        _apply_rows_to_connection(c, files, staging_conn, report)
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
