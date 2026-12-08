"""Legacy JSONL importer storing un-suffixed historical snapshots at version=0."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from storage.config import LEGACY_IMPORT_PROFILE, get_data_dir, get_db_path, get_store_dir
from storage.db import conn as db_conn, write_tx
from storage.locks import file_lock
from storage.migrate import initialize_database
from storage.schema import compute_content_hash, parse_arxiv_id_version

logger = logging.getLogger(__name__)

_LEGACY_EN_FILE_RE = re.compile(r"^(?P<date>\d{4}-\d{2}-\d{2})_AI_enhanced_English\.jsonl$")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


class LegacyImportError(RuntimeError):
    """Raised when legacy JSONL files contain malformed data."""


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
    else:
        cats = []

    primary = str(raw_primary or "").strip()
    if not primary and cats:
        primary = cats[0]
    if primary:
        cats = [primary] + [c for c in cats if c != primary]
    return cats, primary


def _build_legacy_payload(row: dict) -> tuple[int | None, str]:
    raw_rel = row.get("relevance_score")
    if isinstance(raw_rel, bool) or raw_rel is None:
        relevance: int | None = None
    elif isinstance(raw_rel, (int, float)):
        relevance = int(raw_rel)
    else:
        try:
            relevance = int(str(raw_rel).strip())
        except (TypeError, ValueError):
            relevance = None

    ai = row.get("AI") if isinstance(row.get("AI"), dict) else {}
    payload: dict = dict(ai)
    for k in ("tldr", "motivation", "method", "result", "conclusion"):
        payload[k] = str(ai.get(k) or "")

    payload["topic"] = "" if row.get("topic") is None else str(row.get("topic"))
    payload["relevance_reason"] = (
        "" if row.get("relevance_reason") is None else str(row.get("relevance_reason"))
    )
    payload["deep"] = bool(row.get("deep", False))
    raw_tags = row.get("trend_tags")
    payload["trend_tags"] = [str(t) for t in raw_tags] if isinstance(raw_tags, list) else []

    return relevance, json.dumps(payload, ensure_ascii=False)


def _legacy_input_hash(content_hash: str) -> str:
    return hashlib.sha256(f"{content_hash}|{LEGACY_IMPORT_PROFILE}".encode("utf-8")).hexdigest()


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

    files: list[tuple[str, Path]] = []
    for entry in sorted(resolved_data_dir.iterdir(), key=lambda p: p.name):
        if not entry.is_file():
            continue
        m = _LEGACY_EN_FILE_RE.match(entry.name)
        if m:
            files.append((m.group("date"), entry))

    parsed_rows: list[tuple[str, Path, int, dict]] = []
    seen_ids: set[str] = set()
    for file_date, file_path in files:
        report.files_scanned += 1
        with file_path.open("r", encoding="utf-8") as fh:
            for line_no, raw_line in enumerate(fh, start=1):
                line = raw_line.strip()
                if not line:
                    continue
                report.lines_read += 1
                try:
                    item = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise LegacyImportError(
                        f"Malformed JSONL at {file_path}:{line_no}: {exc}"
                    ) from exc
                if not isinstance(item, dict) or not item.get("id"):
                    raise LegacyImportError(
                        f"Missing 'id' object at {file_path}:{line_no}"
                    )
                base_id, _, _ = parse_arxiv_id_version(str(item["id"]))
                seen_ids.add(base_id)

                row_date = str(item.get("date") or "").strip()
                if row_date and _DATE_RE.match(row_date) and row_date != file_date:
                    report.date_conflicts += 1
                    msg = (
                        f"Date mismatch at {file_path}:{line_no} id={base_id}: "
                        f"row_date={row_date} != file_date={file_date}; using file_date"
                    )
                    report.warnings.append(msg)
                    logger.warning(msg)

                parsed_rows.append((file_date, file_path, line_no, item))

    report.unique_ids = len(seen_ids)
    if dry_run:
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
                with write_tx(c):
                    for file_date, file_path, line_no, item in parsed_rows:
                        base_id, parsed_ver, has_explicit = parse_arxiv_id_version(
                            str(item["id"])
                        )
                        version = parsed_ver if has_explicit else 0
                        ts_ms = _date_to_utc_ms(file_date)
                        title = str(item.get("title") or "")
                        summary = str(item.get("summary") or "")
                        authors = _coerce_authors(item.get("authors"))
                        authors_json = json.dumps(authors, ensure_ascii=False)
                        cats, primary_cat = _coerce_categories(
                            item.get("categories"), item.get("primary_category")
                        )
                        cats_json = json.dumps(cats, ensure_ascii=False)
                        c_hash = compute_content_hash(title, summary, authors)
                        abs_url = str(item.get("abs") or f"https://arxiv.org/abs/{base_id}")
                        pdf_url = item.get("pdf") or f"https://arxiv.org/pdf/{base_id}"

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
                                    file_date,
                                    ts_ms,
                                    ts_ms,
                                    ts_ms,
                                    ts_ms,
                                    version,
                                    cats_json,
                                    primary_cat,
                                    abs_url,
                                    pdf_url,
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

                        existing_ver = c.execute(
                            "SELECT content_hash FROM paper_versions WHERE arxiv_id=? AND version=?",
                            (base_id, version),
                        ).fetchone()
                        if existing_ver is not None:
                            if existing_ver["content_hash"] != c_hash:
                                report.hash_conflicts += 1
                                msg = (
                                    f"Content hash mismatch for ({base_id}, v{version}) at "
                                    f"{file_path}:{line_no}; keeping original snapshot"
                                )
                                report.warnings.append(msg)
                                logger.warning(msg)
                            else:
                                report.duplicates_skipped += 1
                        else:
                            c.execute(
                                """INSERT INTO paper_versions (
                                    arxiv_id, version, title, summary, authors_json,
                                    content_hash, content_source, arxiv_published_at,
                                    arxiv_updated_at, first_seen_at
                                ) VALUES (?,?,?,?,?,?,?,?,?,?)""",
                                (
                                    base_id,
                                    version,
                                    title,
                                    summary,
                                    authors_json,
                                    c_hash,
                                    "legacy_inferred",
                                    ts_ms,
                                    ts_ms,
                                    ts_ms,
                                ),
                            )
                            report.versions_inserted += 1

                        # Only insert result if the paired version snapshot exists
                        relevance, payload_json = _build_legacy_payload(item)
                        decision = item.get("decision")
                        if decision not in ("INCLUDE", "EXCLUDE", "UNCERTAIN"):
                            decision = "INCLUDE"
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
                                decision,
                                relevance,
                                payload_json,
                                ts_ms,
                                ts_ms,
                            ),
                        )
                        if cur.rowcount == 1:
                            report.results_inserted += 1
            finally:
                c.close()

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
